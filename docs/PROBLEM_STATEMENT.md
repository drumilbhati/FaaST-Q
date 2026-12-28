# Problem Statement — FaaST-Q

> **FaaST-Q: Adaptive Pull-Based Scheduling for Bounding Cold Starts and Tail Latency in Serverless Computing**

This document defines the research problem, formal constraints, architectural hypotheses, and evaluation criteria for **FaaST-Q** (`faastq`), complementing the Go implementation blueprint in [README.md](../README.md) and the formal baseline, trace-calibration, and metric specifications in [EVALUATION_METHODOLOGY.md](EVALUATION_METHODOLOGY.md).

---

## 1. Context & Motivation

Function-as-a-Service (FaaS) platforms execute short-lived, stateless invocations on multi-tenant worker pools with finite memory. Because cold-starting a sandbox (container/microVM initialization, runtime boot, and dependency loading) takes orders of magnitude longer than warm execution, keeping idle containers warm reduces tail latency—but retaining too many idle containers exhausts worker RAM and triggers evictions or Out-of-Memory (OOM) failures.

Production serverless workloads compound this tension with three simultaneous characteristics:

1. **Highly skewed popularity:** A small fraction of functions receives the majority of invocations, creating hot spots while long-tail functions arrive sporadically.
2. **Heterogeneous memory footprints:** Lightweight handlers (`~128 MB`) share workers with memory-heavy runtimes (`1–2 GB+`).
3. **Open-loop flash-crowd bursts:** Traffic spikes ($5\times\text{–}20\times$ baseline RPS) arrive independently of cluster slowdown, causing queueing delays to accumulate rapidly when placement or keep-alive policies fall behind.

---

## 2. Limitations of Existing Schedulers & Research Gap

### Push-Based Locality Schedulers (`CH-BL` & `CH-RLU`)
**Consistent Hashing with Bounded Loads (`CH-BL`, `c = 1.25`)** preserves warm locality under steady, uniform traffic, but skewed popularity and bursty arrivals overload home workers, inducing queueing delays, cascading ring spillover, and local RAM exhaustion.

**CH-RLU** (Fuerst & Sharma, HPDC 2022) improves on `CH-BL` with SHARDS-based popularity detection, cold/warm forwarding bounds, and stochastic noise over stale loads, but leaves four gaps that FaaST-Q addresses:

1. **Stale push telemetry & high dispatch overhead:** Workers publish 1-minute Linux load averages every `5s` via a centralized Redis store, and OpenWhisk routing averages `1242.6 µs` per decision (orders of magnitude slower than FaaST-Q's `1–5 µs` pure-Go target).
2. **RAM-blind placement:** Forwarding bounds ignore per-function memory footprints ($m_f$) and lack hard admission-side fixed-RAM guardrails (dropping only when the least-loaded server overflows).
3. **Static hand-tuned parameters:** Thresholds (`b = 1.2`, `b_max = 6`, `max_chain_len = 3`, popularity `p = 20%`, Gaussian noise) are fixed manually rather than adapted online as traffic shifts.
4. **Limited scale & burst evaluation:** Tested on $8 \times 32\text{ GB}$ invokers primarily under closed-loop Locust load (with one open-loop ramp peaking at ~`18 RPS`) and a `4–24` server Python simulator.

*(In the 9-policy benchmark matrix, `CH-BL` represents the consistent-hashing baseline family; `CH-RLU` informs the stale-load and burst-analysis gaps above.)*

### Pull-Based Baseline: Hiku (CCGrid 2025)
**Hiku** (Akbari & Hauswirth, CCGrid 2025, `arXiv:2502.15534`) improves warm routing with per-function idle priority queues ($PQ_f$) where workers proactively advertise idle containers, falling back to global least-connections on cold misses. FaaST-Q targets five concrete gaps in Hiku and similar pull-based schedulers:

1. **RAM-blind worker ranking:** Ordering workers solely by active connection count ($\text{Load}(w)$) treats `128 MB` micro-functions and multi-GB functions identically, leading to poor memory packing and premature evictions.
2. **Global least-connections fallback:** Scanning cluster-wide state on cold misses introduces lock/coordination contention and causes burst herding onto the momentarily least-loaded nodes as cluster size grows (`10` to `500+` workers).
3. **Reactive memory safety:** Relying on worker-side force-eviction *after* memory exceeds capacity risks OOM cascades and latency spikes under oversubscribed bursts, instead of enforcing admission-side RAM guardrails at dispatch time.
4. **Static scheduling policy:** Fixed keep-alive TTLs, fixed load weights, and fixed fallback rules cannot adapt when the cluster transitions between steady low-memory regimes, memory-starved regimes, and flash-crowd bursts.
5. **Unstressed evaluation methodology:** Hiku was evaluated on $5 \times 16\text{ GB}$ VMs with 40 functions under closed-loop `k6` load (up to `78 RPS`, `14.9 µs` average scheduling overhead)—a regime that hides coordinated omission, memory oversubscription, and open-loop tail-latency blowups.

---

## 3. Formal Problem Formulation

Consider a cluster of workers $W$, where each worker $w \in W$ has a strict, fixed memory budget $\text{RAM}_{\max}(w)$, and an open-loop stream of invocations for functions $f \in F$ with per-function memory requirements $m_f$ and execution times.

### Objectives

Design a pure-Go distributed FaaS scheduler that jointly minimizes:

1. **End-to-end tail latency:** `p99`, `p99.9`, and `p99Slowdown` ($\text{response time} / \text{exec time}$).
2. **Cold-start rate and memory waste:** Fraction of invocations incurring cold starts (`coldStartRate`), alongside Wasted Memory Time (`WMT`) and Effective Memory Conservation Ratio (`EMCR`).
3. **Control-plane hot-path overhead:** `1–5 µs` dispatch latency (`OnArrival`), `0 B/op` and `0 allocs/op` on the fast path, and high throughput per Go core.

### Hard Constraints

- **Per-worker fixed memory ceiling (zero OOM target):**

$$\text{RAM}_{\text{used}}(w) \le \text{RAM}_{\max}(w) \quad \forall w \in W$$

- **Hot-path determinism:** Scheduling decisions must never block on synchronous network telemetry scraping or external ML inference RPCs.
- **Bounded adaptation safety:** Any online learning mechanism must never disable admission-side RAM guardrails or destabilize warm-queue invariants during exploration.

---

## 4. Core Architectural Hypothesis: Two-Speed "Player–Coach" Scheduling

A key challenge in applying reinforcement learning (RL) to serverless scheduling is timescale mismatch: per-request RL inference is far too slow for microsecond dispatch and unsafe when exploratory actions violate memory limits.

FaaST-Q resolves this by separating **microsecond routing** from **slow-loop policy adaptation**:

1. **The Player (Fast Path — Sharded Pull-Based Dispatcher):**
   - Shards per-function warm min-heaps (`shards[fnID % K]`) using pointer-free `noscan` value structs (`WorkerState`, `WarmOffer`) to guarantee `0 allocs/op` on `OnArrival`.
   - Reads the current strategy `Playbook` via a single lock-free `atomic.Pointer[Playbook]` load.
   - Uses two-level lazy deletion (`WorkerEpoch` for worker failures/resyncs + per-`(fnID, workerID)` idle counts for single-function evictions) and bounded `PlaybookEpoch` re-scoring (`maxRescoreSteps = 4`) so evictions and playbook weight updates never trigger stop-the-world heap rebuilds or false cross-function invalidations.
   - Enforces warm spillover load guardrails (`Load < SpilloverLoadThresh`, `0` additional RAM deduction since warm sandboxes are already resident) and a non-overridable cold-path Hard RAM Guardrail (`FreeRAMMB >= memReqMB` via atomic bit-packed CAS scoreboard) with constant-time Power-of-$k$ cold placement.
2. **The Coach (Slow Path — Pure-Go In-Process RL):**
   - Runs off the hot path on a `60s` tick with a `5s` tripwire poll (waking early on `>25%` jumps in `coldStartRate` or `avgRAMUsage`, with sample-weighted updates so noisy truncated windows do not corrupt the table).
   - Discretizes cluster telemetry into $9$ compact states ($3\text{ RAM levels} \times 3\text{ traffic regimes}$) and selects among $4$ pre-validated immutable playbooks (`PlaybookWarmFirst`, `PlaybookBalanced`, `PlaybookMemoryTight`, `PlaybookBurstSpread`)—yielding $36$ state-action cells that converge quickly and remain interpretable.
   - Optimizes a normalized composite reward over lock-free window telemetry:

$$r_t = -\Bigl(0.5 \cdot \min\bigl(1, \tfrac{\text{p99Slowdown} - 1}{S_{\max}}\bigr) + 0.3 \cdot \text{coldStartRate} + 0.2 \cdot \text{guardrailOrOOMRate}\Bigr)$$

   - Communicates `TTLScale` alongside `BaseTTL` so worker daemons adjust retention cluster-wide without discarding per-function inter-arrival histogram intelligence.

---

## 5. Success Criteria & Experimental Validation

To prove that both the **pull-based RAM-aware Player** and the **slow-loop RL Coach** contribute measurable gains, FaaST-Q must be evaluated across three environments under a unified `Scheduler` interface (`OnArrival`, `OnWorkerOffer`, `OnWorkerEvict`, `OnWorkerStatus`). Exact baseline rules, open-loop Azure trace calibration (`start = end_timestamp - duration` combined with `AzureFunctionsDataset2019` memory tiers), and metric formulas are specified in [EVALUATION_METHODOLOGY.md](EVALUATION_METHODOLOGY.md):

1. **Trace-Driven Discrete-Event Simulator (Go):**
   - Open-loop arrival schedules (Azure Functions / Huawei-style burst traces plus $5\times\text{–}20\times$ synthetic flash-crowd bursts), heterogeneous memory classes (`128 MB` to `2 GB`), $1.5\times\text{–}3\times$ RAM oversubscription, and scaling sweeps (`10` to `500+` workers).
2. **9-Policy Benchmark & Ablation Suite:**
   - **5 Static Baselines:** Consistent Hashing (CH-BL, $c=1.25$), Least-Loaded, Greedy Packing, Hermod-style Static Hybrid, Vanilla Hiku.
   - **4 FaaST-Q Ablations:** Static Balanced (Player only), Rule-Based Switcher (hand-coded `if`/`else` over the 4 playbooks), Bandit Coach (Discounted UCB), and Tabular Q-Learning Coach (constant-$\alpha$).
   - **Sweeps:** Coach tick intervals (`15s`, `30s`, `60s`, `60s + 25% tripwire`), Power-of-$k$ ($k \in \{2, 3, 4\}$), RAM guardrails on vs. off, and lazy `PlaybookEpoch` re-scoring vs. eager heap rebuild.
3. **Docker / containerd Multi-Worker Testbed & `testing.B` Microbenchmarks:**
   - Validate real cgroup memory enforcement, cold-start boot latency, adaptive TTL scaling, `0` worker OOMs, and `0 allocs/op` (`~1–5 µs`) dispatch overhead.

---

## 6. Strict Guardrails & Non-Goals

- **100% Pure Go:** No Python, PyTorch, TensorFlow, or external ML sidecars across scheduler, worker daemons, or simulator.
- **No per-request RL routing:** RL selects high-level playbooks on the slow loop (`~60s`), never individual workers per request.
- **No synchronous telemetry polling:** Hot-path routing relies exclusively on in-memory predicted reservations reconciled asynchronously by worker reports.
- **Non-overridable memory safety:** Hard worker RAM budgets hold unconditionally under every playbook and exploration step.
- **Open-loop latency rigor:** All latency evaluations must avoid closed-loop coordinated omission so queueing delays appear faithfully in `p99` and `p99.9`.
