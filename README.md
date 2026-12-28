# FaaST-Q (`faastq`)

> **FaaS** (Function-as-a-Service) + **T** (Tail-latency & Two-speed) + **Q** (Pull-based idle Queues + Q-learning)

**FaaST-Q** is a pure-Go, two-speed, pull-based serverless scheduler that pairs a lock-free microsecond dispatch path and hard fixed-RAM worker guardrails with a lightweight, slow-loop Q-learning strategy coach.

- **Language & Stack:** Pure Go (zero external ML/Python sidecars), trace-driven discrete-event simulator, and Docker multi-worker testbed.
- **Problem Formulation:** See [docs/PROBLEM_STATEMENT.md](docs/PROBLEM_STATEMENT.md) for the full formal problem statement, research gaps, and success criteria.
- **Design Decisions & Diagrams:** See [docs/design/DESIGN_DECISIONS.md](docs/design/DESIGN_DECISIONS.md) for architecture diagrams (`design.drawio`, `pull_model.drawio`) and the engineering decision log.

---

## 1. Problem Statement & Research Gap

Serverless (FaaS) platforms face skewed function popularity, heterogeneous container memory footprints, and sharp invocation bursts under finite worker RAM. Existing approaches leave an open gap:

- **Push-based locality schedulers (e.g., Consistent Hashing with Bounded Loads / CH-BL):** Preserve warm containers under uniform traffic, but suffer from hot-worker congestion, cascading overflows, and OOM pressure under skewed or bursty loads.
- **Pull-based baseline — Hiku (Akbari & Hauswirth, CCGrid 2025, arXiv:2502.15534):** Introduces per-function idle priority queues ($PQ_f$) where idle workers proactively signal readiness, with a global least-connections fallback on cold misses. Key gaps FaaST-Q targets:
  1. **RAM-blind load tracking:** Ranks workers solely by active connection count ($\text{Load}(w)$), treating tiny and multi-GB functions identically.
  2. **Global least-connections fallback:** Scans cluster-wide state on cold misses, increasing contention and burst herding as cluster size grows.
  3. **Reactive memory safety:** Relies on local worker force-eviction after memory exceeds capacity instead of admission-side RAM guardrails.
  4. **Static policy:** Cannot adapt keep-alive TTL, scoring weights, or spreading width when traffic shifts from steady to bursty or memory-starved.
  5. **Unstressed evaluation:** Evaluated on $5 \times 16\text{ GB}$ VMs with 40 functions under closed-loop k6 load (up to 78 RPS, 14.9 µs average overhead), masking memory pressure, OOM cascades, and open-loop tail spikes.

---

## 2. Optimization Objectives & Hard Constraints

FaaST-Q solves a constrained multi-objective problem:

- **Minimize:** End-to-end tail latency (`p99`, `p99.9`), cold-start rate (`%`), and hot-path scheduling overhead (target: `1–5 µs` decision latency, high throughput per Go core).
- **Hard Constraint:** Every worker $w \in W$ operates under a strict fixed memory budget:

$$\text{RAM}_{\text{used}}(w) \le \text{RAM}_{\max}(w)$$

The goal is to prevent OOM cascades during traffic spikes and RL exploration (target: `0` worker OOMs).

---

## 3. Core Architecture: Two-Speed "Player–Coach" Design

FaaST-Q strictly separates fast-path routing from slow-loop policy learning so adaptation does not degrade dispatch latency or cluster stability.

![FaaST-Q Two-Speed Player–Coach Architecture](docs/design/diagrams/design.png)

*(Editable source: [docs/design/diagrams/design.drawio](docs/design/diagrams/design.drawio) • Pull-model diagram & design log: [docs/design/DESIGN_DECISIONS.md](docs/design/DESIGN_DECISIONS.md))*

### A. The Player (Fast Path — Sharded Pull-Based Go Dispatcher)

Handles every incoming invocation (`OnArrival`) inside `shards[fnID % K]` with a short-held `sync.Mutex`, custom `[]WarmOffer` binary min-heap, pointer-free `noscan` value structs (`0 B/op`, `0 allocs/op`), and a single `atomic.Pointer[Playbook]` read per arrival.

- **Predicted Telemetry Scoreboard (No Synchronous Telemetry Polling):** Scraping live OS CPU/RAM stats over the network is too slow and goes stale on millisecond functions. Instead, the Player maintains a lightweight atomic CAS `WorkerState` scoreboard per worker (bit-packed `(Load, FreeRAMMB)`). On dispatch, it immediately increments predicted load (and reserves estimated container RAM on cold starts only, since warm reuse allocates `0` additional RAM) so burst arrivals do not herd onto booting nodes. Incoming `OFFER`s decrement predicted load, `EVICT`s credit reclaimed `MemMB`, and periodic worker `STATUS` heartbeats asynchronously reconcile drift.
- **Warm-Start Path (Pull-Based Idle Queues + Two-Level Lazy Invalidation & Re-Scoring):** Workers with idle warm containers proactively register `WarmOffer` entries in per-function min-heaps. Rather than doing a stop-the-world heap rebuild whenever a worker fails, evicts, or the Coach swaps playbook weights, each offer uses two-level lazy deletion (`WorkerEpoch` for worker failures/resyncs + per-`(fnID, workerID)` idle counts inside the shard for single-function evictions) and `PlaybookEpoch` for amortized lazy re-scoring capped at `maxRescoreSteps` per arrival.
- **Cold-Start Path (Power-of-$k$ + Hard RAM Guardrail):** When `popBestWarm` finds no valid candidate (or active load hits `pb.SpilloverLoadThresh`), `OnArrival` falls through to Power-of-$k$ cold placement parameterized by `pb.ColdK` and `pb.PackAtLowLoad`. Any cold-start candidate where `FreeRAMMB < memReqMB` is strictly rejected via atomic CAS regardless of active playbook.
- **Async Background Path:** Container eviction notifications (`OnWorkerEvict`), TTL expiration bookkeeping (`OnWorkerOffer`), and worker telemetry drift reconciliation (`OnWorkerStatus`) run off the hot path.

### B. The Coach (Slow Path — Lightweight In-Process RL)

Runs asynchronously in its own Go goroutine on a `60s` tick (with a `5s` fast tripwire poll that wakes the Coach early if `coldStartRate` or `avgRAMUsage` jumps by `> 25%`).

- **Algorithms (Pure Go, Pluggable `Learner` Interface):**
  - **v1:** Discounted UCB Contextual Bandit ($\gamma_{\text{ucb}} \approx 0.90$ so old traffic regimes decay naturally).
  - **v2:** Constant-$\alpha$ Tabular Q-Learning (captures cross-minute carry-over effects of keep-alive TTL and warm memory occupancy under traffic drift).
- **Compact Discrete State Space ($3 \times 3 = 9$ states):** `RAMLevel` (`Low` $<50\%$, `Med` $50\text{–}75\%$, `High` $\ge 75\%$) $\times$ `TrafficRegime` (`Steady`, `Rising` $>+20\%$ arrivals, `Bursty` $>+50\%$ arrivals or $\ge 20\%$ cold-start rate), yielding $9 \times 4 = 36$ cells that converge in minutes and can be printed directly in logs.
- **Discrete Action Space ("Playbooks"):** Rather than tuning continuous knobs independently, the Coach selects from 4 pre-validated immutable `Playbook` structs and swaps them into the Player via `atomic.Pointer[Playbook]`:
  1. **Warm-First (`PlaybookWarmFirst`):** High retention (`TTLScale: 1.5`, `BaseTTL: 90s`), strong warm-reuse preference (`CPUWeight: 4`, `RAMWeight: 1`), `ColdK: 2`, `PackAtLowLoad: true`, `SpilloverLoadThresh: 12`. Suited for steady traffic with ample RAM.
  2. **Balanced (`PlaybookBalanced`):** Moderate retention (`TTLScale: 1.0`, `BaseTTL: 45s`), balanced weights (`CPUWeight: 5`, `RAMWeight: 5`), `ColdK: 2`, `PackAtLowLoad: true`, `SpilloverLoadThresh: 8`. Default baseline.
  3. **Memory-Tight (`PlaybookMemoryTight`):** Short retention (`TTLScale: 0.4`, `BaseTTL: 15s`), heavy RAM-headroom weight (`CPUWeight: 3`, `RAMWeight: 10`), `ColdK: 2`, `PackAtLowLoad: false`, `SpilloverLoadThresh: 8`. Defensive mode under high cluster RAM pressure.
  4. **Burst-Spread (`PlaybookBurstSpread`):** Wider cold-start sampling (`ColdK: 4`), stronger CPU-load weight (`CPUWeight: 10`, `RAMWeight: 4`), `TTLScale: 0.8`, `BaseTTL: 30s`, `PackAtLowLoad: false`, `SpilloverLoadThresh: 4` to prevent hot-spotting during traffic spikes.
- **Reward Function:** Computed over the previous Coach window from lock-free telemetry (`atomic.Uint64` counters + fixed-bucket/ring-buffer latency histogram) using `p99Slowdown`, `coldStartRate`, and `guardrailOrOOMRate` (aligned with WMT / EMCR evaluation).
- **Safety Boundary:** The Coach only adjusts playbook parameters (`TTLScale`, `BaseTTL`, `CPUWeight`, `RAMWeight`, `ColdK`, `PackAtLowLoad`, `SpilloverLoadThresh`). It cannot disable or override the Player's fixed worker RAM guardrails.

---

## 4. Pure-Go Architectural Design

### 4.1 Immutable Playbooks & Atomic Strategy Swaps

Every hot-path struct is kept pointer-free so Go's garbage collector marks backing slices `noscan` and avoids heap allocations during dispatch. The Coach publishes a new immutable playbook via a single `atomic.Pointer` swap, which the Player reads once per incoming invocation.

| Playbook | Role | `TTLScale` / `BaseTTL` | CPU / RAM Weights | Cold-Start $k$ | Pack at Low Load | Spillover Load Threshold |
| --- | --- | --- | --- | --- | --- | --- |
| **Warm-First** | Locality mode for steady traffic with ample RAM | `1.5×` / `90s` | `4` / `1` | `2` | Yes | `12` |
| **Balanced** | Default baseline | `1.0×` / `45s` | `5` / `5` | `2` | Yes | `8` |
| **Memory-Tight** | Defensive mode under high cluster RAM pressure | `0.4×` / `15s` | `3` / `10` | `2` | No | `8` |
| **Burst-Spread** | High-$k$ spreading + CPU-weighted under bursts | `0.8×` / `30s` | `10` / `4` | `4` | No | `4` |

- **Why `TTLScale` alongside `BaseTTL`:** Worker daemons already maintain per-function inter-arrival histograms and adaptive keep-alive TTLs. Piggybacking `TTLScale` on dispatch decisions (or periodic broadcasts) lets the Coach scale retention cluster-wide without discarding each worker's local histogram intelligence.
- **Unified Simulator & Cluster Contract:** Carrying `TTLScale` in the scheduler decision lets the exact same arrival, offer, eviction, and status-update interface drive both the Docker/containerd testbed and the discrete-event simulator.

### 4.2 Zero-Allocation Warm Heap & Lazy Re-Scoring

Because each per-function idle min-heap orders warm offers by a composite CPU + used-RAM score, changing playbook weights makes existing heap entries stale. Instead of triggering a stop-the-world heap rebuild on every playbook swap:

1. **Pointer-free value structs (`noscan`) & atomic CAS scoreboard:** Worker state (active load, total/free RAM, and worker-wide `WorkerEpoch`) and heap entries (score, worker ID, `WorkerEpoch`, and `PlaybookEpoch`) contain no pointers, backed by bit-packed atomic `(Load, FreeRAMMB)` reservations so cross-shard dispatch stays race-free at `0 B/op` and `0 allocs/op`.
2. **Two-level lazy deletion (`WorkerEpoch` + per-`(fnID, workerID)` idle count):** Popped offers whose `WorkerEpoch` lags behind the worker's current version (crash/timeout/resync) or whose shard-local per-`(fnID, workerID)` idle count is `0` (single-function eviction) are discarded immediately without falsely invalidating other warm functions on the same worker.
3. **Warm spillover & cold-path Hard RAM guardrails:** On warm hits, idle sandbox memory is already resident (`0` additional RAM allocated), so `popBestWarm` gates on worker liveness and `Load < pb.SpilloverLoadThresh` (CAS `Load++`). On cold starts, any candidate with `FreeRAMMB < memReqMB` is rejected unconditionally via atomic CAS—the Coach can never override memory safety.
4. **Bounded lazy re-scoring (`PlaybookEpoch`):** If a popped offer was scored under an older playbook epoch, it is re-scored using the active playbook's normalized (`0..1000`) integer fixed-point CPU and RAM weights and re-inserted—capped at a small fixed step budget (`4` re-scores per arrival). This amortizes weight shifts across arrivals and keeps dispatch latency bounded (`~1–5 µs`).
5. **Cold-start fallback:** If no valid warm offer remains, dispatch falls through to constant-time Power-of-$k$ cold placement parameterized by the active playbook's `ColdK` and `PackAtLowLoad`.

### 4.3 Pure-Go Coach Loop (`60s` Tick + Tripwire)

The Coach runs asynchronously in its own goroutine (or on simulated clock ticks), completely decoupled from the arrival path:

- **9-State $\times$ 4-Playbook Table (`36` cells):**
  - **RAM Pressure (`3` levels):** `Low` (`< 50%` avg cluster RAM), `Med` (`50%–75%`), `High` (`≥ 75%`).
  - **Traffic Regime (`3` levels):** `Steady`, `Rising` (`> +20%` arrival-rate jump vs. prior window), `Bursty` (`≥ +50%` arrival spike or `≥ 20%` cold-start rate).
- **Pluggable Learners (Side-by-Side Comparison):**
  - **v1 Contextual Bandit:** Discounted UCB ($\gamma_{\text{ucb}} \approx 0.90$) so stale traffic regimes decay naturally.
  - **v2 Tabular Q-Learning:** Constant-$\alpha$ updates ($\alpha \approx 0.20$, $\gamma \approx 0.60$, $\epsilon \approx 0.08$) to track traffic drift and capture cross-minute keep-alive TTL carryover, initialized with domain-sensible warm-start priors (e.g., favoring *Memory-Tight* at high RAM and *Burst-Spread* under bursts).
  - **Rule-Based Baseline:** Hand-coded `if`/`else` switcher over the exact same 4 playbooks to isolate the value of RL.
- **Lock-Free Telemetry & Early Tripwire Wake-Up:**
  - The Player increments lock-free atomic counters (arrivals, cold starts, guardrail rejections, evictions) and records latency samples in a fixed-bucket/ring-buffer histogram so computing `p99` slowdown allocates nothing.
  - Alongside the `60s` normal tick, a `5s` poll checks for `> 25%` spikes in cold-start rate or cluster RAM usage and wakes the Coach early. Early wake-ups down-weight the RL update (or skip learning below a minimum sample floor such as `30` requests) so the Coach switches defensively without letting noisy low-sample `p99` values corrupt the Q-table.
- **Normalized Composite Reward:**

$$r_t = -\Bigl(0.5 \cdot \min\bigl(1, \tfrac{\text{p99Slowdown} - 1}{S_{\max}}\bigr) + 0.3 \cdot \text{coldStartRate} + 0.2 \cdot \text{guardrailOrOOMRate}\Bigr)$$

### 4.4 Repository & Package Architecture

- **Binaries & CLI (`cmd/`, named `faastq` / `faastq-*`):**
  - `cmd/scheduler` (`faastq-scheduler`) — Live FaaST-Q control plane (Player + Coach).
  - `cmd/worker` (`faastq-worker`) — RAM-capped Docker/containerd worker daemon (idle offers, priority eviction, adaptive TTL).
  - `cmd/sim` (`faastq-sim`) — Calibrated high-scale discrete-event simulator CLI.
- **Core Packages (`pkg/`):**
  - `pkg/scheduler` — Unified scheduler interface, sharded Player, custom warm min-heap, immutable playbooks, and static baselines.
  - `pkg/coach` — State encoder, Q-learner, Discounted UCB, rule-based switcher, and tick/tripwire Coach loop.
  - `pkg/worker` — Sandbox pool, cgroup RAM monitor, inter-arrival idle histogram, and priority evictor.
  - `pkg/proto` — Wire messages for dispatch, warm offers, evictions, and worker status.
  - `pkg/sim` — Azure/Huawei-style burst trace loader, discrete-event clock, and metrics collector.

---

## 5. Evaluation Strategy & Experimental Rigor

Validation spans two complementary environments plus Go microbenchmarks:

1. **Trace-Driven Discrete-Event Simulator (`pkg/sim/`, `cmd/sim/`):**
   - Open-loop load generation (avoiding closed-loop coordinated omission) replaying Microsoft Azure Functions / Huawei-style burst invocation traces plus synthetic flash-crowd bursts ($5\times\text{–}20\times$ baseline RPS).
   - Heterogeneous function memory classes (e.g., `128 MB` micro-handlers mixed with `1–2 GB` heavy functions) under controlled RAM oversubscription ($1.5\times\text{–}3\times$ cluster capacity).
   - Cluster scaling sweeps from `10` to `500+` workers.
2. **Docker/containerd Multi-Worker Testbed (`cmd/worker/`, `cmd/scheduler/`):**
   - Real containers with enforced cgroup memory caps to validate actual cold-start boot latency, container eviction behavior, adaptive TTL scaling, and OOM prevention.
3. **Control-Plane Microbenchmarks (`testing.B`):**
   - Verify `0 B/op`, `0 allocs/op` on `OnArrival`, and measure `p50`/`p99`/`p99.9` dispatch latency (`~1–5 µs`) and throughput per Go core under high goroutine concurrency, pitting the sharded `FaaSTQScheduler` against lock-based Hiku $PQ_f$.

### 9-Policy Benchmark Matrix, Ablations & Metrics

All 9 policies sit behind the exact same `Scheduler` interface (`OnArrival` / `OnWorkerOffer` / `OnWorkerEvict` / `OnWorkerStatus`):

| Category | Specification |
| --- | --- |
| **Static Baselines (5)** | Consistent Hashing (CH-BL, $c=1.25$), Least-Loaded, Greedy Packing, Hermod-style Static Hybrid, Vanilla Hiku (pull + global least-connections) |
| **FaaST-Q Ablations (4)** | `FaaST-Q (Static Balanced)` (Player with fixed playbook), `FaaST-Q (Rule-Based Switcher)` (hand-coded `if`/`else` over the 4 playbooks), `FaaST-Q (Bandit Coach)` (Discounted UCB), `FaaST-Q (Q-Learning Coach)` (Constant-$\alpha$ Tabular Q-Learning) |
| **Targeted Sweeps** | Coach tick interval (`15s` / `30s` / `60s` / `60s + 25% tripwire` to plot adaptation speed vs. decision churn), Power-of-$k$ ($k \in \{2, 3, 4\}$), RAM guardrails on vs. off, lazy `PlaybookEpoch` re-scoring vs. eager heap rebuild |
| **Metrics** | `p50` / `p99` / `p99.9` end-to-end latency & `p99Slowdown`, WMT / EMCR, cold-start rate (`%`), OOM count & guardrail rejections, forced-eviction rate, RAM-utilization CV & request-count CV, scheduler decision latency & `allocs/op`, throughput per core |

---

## 6. Non-Goals & Strict Guardrails

- **Pure Go only:** Do not introduce Python, PyTorch, TensorFlow, or external RPC-based ML inference servers.
- **No per-request RL routing:** The RL Coach tunes playbooks on the slow loop (`~60s`); it never selects individual workers per request.
- **No live telemetry scraping on the hot path:** Use in-memory predicted reservations reconciled asynchronously by worker updates.
- **Never compromise RAM guardrails:** Hard worker memory ceilings must remain enforced on every playbook, including during RL exploration.
- **Avoid closed-loop benchmarks:** All latency evaluations must use open-loop arrival schedules so queueing delays surface accurately in `p99` and `p99.9`.
