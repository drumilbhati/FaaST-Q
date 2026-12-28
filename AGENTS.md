---
description: Project context, architectural invariants, naming conventions, and repo guardrails for FaaST-Q.
---

# AGENTS.md — FaaST-Q (`faastq`)

Context, architectural invariants, and engineering guardrails for AI coding agents working in this repository.

## 1. Project Identity & Naming

- **Project:** **FaaST-Q** (*Adaptive Pull-Based Scheduling for Bounding Cold Starts and Tail Latency in Serverless Computing*).
  - **FaaS** = Function-as-a-Service | **T** = Tail-latency & Two-speed | **Q** = Pull-based idle **Q**ueues + **Q**-learning.
- **CLI / Binary / Module Naming:** Always use **`faastq`** (`faastq`, `faastq-scheduler`, `faastq-worker`, `faastq-sim`). **Never** use `faast-q` in module paths, binaries, packages, or flags.
- **Academic Context:** BTEP project by Drumil Bhati (`AU2340211`), supervised by Prof. Sanjay Chaudhary.
- **Core Pitch:** A two-speed, pull-based Go serverless scheduler that pairs a lock-free microsecond dispatch path and non-overridable fixed-RAM worker guardrails with a lightweight, slow-loop RL strategy coach.

## 2. Problem Context & Research Gaps

Agents should understand *why* each invariant exists before modifying scheduling or evaluation code:

- **Optimization Goal:** Jointly minimize **p99 / p99.9 end-to-end latency**, **cold-start rate**, and **hot-path dispatch overhead** (`1–5 µs`, high throughput per Go core) under a **hard fixed worker RAM constraint** (`RAM_used(w) <= RAM_max(w)`, target `0` worker OOMs).
- **Limitations of Push-Based Locality Baselines (CH-BL, PASch, CH-RLU):** Consistent hashing preserves warm locality under uniform traffic, but skewed popularity and bursty arrivals overload hot workers, causing cascading overflows, queueing jitter, and OOM pressure.
- **Limitations of Pull-Based Baseline — Hiku (Akbari & Hauswirth, CCGrid 2025, `arXiv:2502.15534`):**
  1. **RAM-blind load proxy:** Ranks per-function idle queues (`PQ_f`) and fallback solely by active connection count (`Load(w)`), treating 128 MB and 2 GB functions identically.
  2. **Global least-connections fallback:** Scans cluster-wide state on cold misses, creating burst herding and scaling overhead.
  3. **Reactive local eviction:** Lacks admission-side RAM guardrails; workers force-evict only after breaching capacity.
  4. **Static policy:** Cannot adapt TTL scaling, scoring weights, or cold-start spreading as traffic shifts between steady, rising, and bursty regimes.
  5. **Unstressed evaluation:** Tested on 5 × 16 GB VMs with 40 functions under closed-loop k6 load (<= 78 RPS, 14.9 µs avg overhead), masking memory pressure, OOM cascades, and open-loop tail spikes.
- **Online Learning vs. Replay Traces:** FaaST-Q learns **online** from live cluster feedback (with optional heuristic/simulator warm-start priors in the 36-cell table) and requires **no offline ML dataset or training pipeline**. Public cloud traces (`AzurePublicDataset`, Huawei Cloud) are used strictly for **open-loop replay benchmarking**.

## 3. Key Repository Files & Documentation Guardrails

- [README.md](README.md) — Conceptual architecture, playbooks, package layout, and 9-policy benchmark matrix. **Keep `README.md` conceptual—never add raw Go code blocks to it.**
- [docs/PROBLEM_STATEMENT.md](docs/PROBLEM_STATEMENT.md) — Formal problem formulation, gaps in Hiku (`arXiv:2502.15534`) and CH-BL/CH-RLU, hard RAM constraints, and evaluation rigor. Keep aligned with any architectural changes.
- [BTEP/Reports/Proposal/btep_proposal.tex](BTEP/Reports/Proposal/btep_proposal.tex) — BTEP project proposal. **Strict 3-page limit.** Keep edits concise, factual, and in the author's plain, direct writing style (no marketing adjectives or AI buzzwords).
- [BTEP/Papers/](BTEP/Papers/) — Reference PDFs (`Hiku.pdf` → `\cite{akbari2025hiku}`, `CH-RLU.pdf` → `\cite{fuerst2022chrlu}`). Do not modify or commit new unrequested binaries here.

## 4. Core Architecture & Strict Invariants

### 100% Pure Go
- Use **Go only** across the scheduler, RAM-capped worker daemon, Docker/containerd integration, and discrete-event simulator.
- **Never** introduce Python, PyTorch, TensorFlow, ONNX runtimes, or external ML inference sidecars/RPCs.
- Prefer the Go standard library over third-party dependencies, especially in `pkg/scheduler/` and `pkg/coach/`.

### Two-Speed "Player–Coach" Design

1. **The Player (Fast Path — `pkg/scheduler/`):**
   - Sharded pull-based dispatcher (`shards[fnID % K]` with short-held `sync.Mutex`) and a custom `[]WarmOffer` binary min-heap per function shard.
   - **Zero-allocation hot path (`0 B/op`, `0 allocs/op`, target `1–5 µs`):**
     - Keep `WorkerState`, `WarmOffer`, and hot-path slices pointer-free (`noscan`) so GC scan time stays minimal.
     - Use integer fixed-point arithmetic (`CPUWeight`, `RAMWeight`, both `Load` and `usedRAMRatio` normalized to `0..1000`) in `scoreWorker`—no float math, reflection, map allocations, or interface boxing on the dispatch hot path.
   - **Lazy heap maintenance:**
     - Use two-level lazy deletion: `WorkerEpoch` (bumped only on worker crash/timeout/resync) + per-`(fnID, workerID)` idle offer count inside each shard (for single-function evictions).
     - Use `PlaybookEpoch` bounded by `maxRescoreSteps = 4` for amortized lazy re-scoring after playbook swaps. **Never** run stop-the-world heap rebuilds on the hot path.
   - **Cold fallback:** Constant-time Power-of-k (`pb.ColdK`, `pb.PackAtLowLoad`, up to `2*k` bounded probes, wait-free deterministic SplitMix64 RNG). **Never** perform global O(|W|) cluster scans in FaaST-Q's cold path (global scans belong only in baseline implementations like Vanilla Hiku or Least-Loaded).
   - **Atomic CAS predicted telemetry scoreboard (no synchronous scraping):** Bit-pack `(Load uint32, FreeRAMMB uint32)` per worker in `atomic.Uint64`; update immediately on dispatch (`Load++` on warm hits with `0` RAM deduction; `Load++` + reserve `memReqMB` on cold starts), saturating-decrement `Load` on `OnWorkerOffer`, credit `EvictEvent.MemMB` on `OnWorkerEvict`, and reconcile drift asynchronously via worker `STATUS` reports.
   - **Hard RAM guardrail (non-overridable):** Reject any **cold-start** candidate worker where `FreeRAMMB < memReqMB` (target: `0` worker OOMs) regardless of active `Playbook` or RL exploration step (warm hits reuse already-resident sandbox RAM and gate on liveness + `Load < pb.SpilloverLoadThresh`).

2. **The Coach (Slow Path — `pkg/coach/`):**
   - Runs in an asynchronous background goroutine (or on simulated clock ticks in `pkg/sim/`) on a `60s` tick with a `5s` poll tripwire waking early on `>25%` jumps in `coldStartRate` or `avgRAMUsage`.
   - Down-weight RL updates on truncated tripwire windows, and **skip updates when window samples < 30**.
   - **Never** perform per-request RL worker selection.
   - **Compact state-action space (`9 × 4 = 36` cells):**
     - 3 `RAMLevel` buckets (`<50%`, `50–75%`, `>=75%`) × 3 `TrafficRegime` buckets (`Steady`, `Rising`, `Bursty`).
     - 4 immutable `Playbook` structs (`PlaybookWarmFirst`, `PlaybookBalanced`, `PlaybookMemoryTight`, `PlaybookBurstSpread`) published atomically to the Player via `atomic.Pointer[Playbook]`.
   - **Pluggable `Learner` interface:** Support side-by-side evaluation of `DiscountedUCB` (v1), constant-alpha `QLearner` with warm-start priors (v2), and `RuleBasedSwitcher`.
   - **Adaptive TTL scaling:** Carry `TTLScale` alongside `BaseTTL` in `Decision` so worker daemons scale their per-function adaptive keep-alive histograms cluster-wide.
   - **Lock-free telemetry & reward:** Collect hot-path metrics via `atomic.Uint64` counters and a fixed-bucket/ring-buffer histogram for `p99Slowdown`. Optimize the normalized penalty combining `p99Slowdown`, `coldStartRate`, and `guardrailOrOOMRate`.

3. **Worker Daemon & Wire Protocol (`pkg/worker/`, `pkg/proto/`):**
   - Workers enforce real cgroup memory caps, maintain local idle sandbox pools with per-function adaptive TTL histograms and priority eviction, and proactively emit `OFFER`, `EVICT`, and periodic `STATUS` messages to the scheduler.
   - Keep `pkg/proto/` wire messages (`DISPATCH`, `OFFER`, `EVICT`, `STATUS`) compact and allocation-conscious.

## 5. Planned Repository Layout & Evaluation Matrix

```text
cmd/
  scheduler/   # faastq-scheduler (Player + Coach)
  worker/      # faastq-worker (cgroup RAM monitor, OFFER/EVICT, adaptive TTL)
  sim/         # faastq-sim (discrete-event simulator CLI)
pkg/
  scheduler/   # Unified Scheduler interface, Player, warmHeap, Playbook, baselines
  coach/       # State encoder, QLearner, DiscountedUCB, RuleBasedSwitcher, Coach loop
  worker/      # Sandbox pool, cgroup RAM monitor, idle histogram, priority evictor
  proto/       # Wire messages (DISPATCH, OFFER, EVICT, STATUS)
  sim/         # Open-loop Azure/Huawei trace loader, discrete-event clock, metrics
docs/          # Problem statement, design notes, experiment specs
BTEP/          # LaTeX reports/proposals and reference papers
```

### Unified `Scheduler` Interface & 9-Policy Matrix
- All 9 evaluated policies must implement the **same `Scheduler` interface** (`OnArrival`, `OnWorkerOffer`, `OnWorkerEvict`, `OnWorkerStatus`) shared across `pkg/sim` and the Docker/containerd testbed:
  - **5 Static Baselines:** CH-BL (`c = 1.25`), Least-Loaded, Greedy Packing, Hermod-style Hybrid, Vanilla Hiku.
  - **4 FaaST-Q Variants / Ablations:** Static Balanced, Rule-Based Switcher, Bandit Coach (`DiscountedUCB`), Q-Learning Coach (`QLearner`).

### Open-Loop Benchmarking & Trace Rules
- **Open-loop load generation only:** Requests must arrive on schedule independent of worker backlog so queueing delays appear honestly in `p99` and `p99.9` (never use closed-loop VU sleep loops that hide coordinated omission).
- **Trace composition:** Combine `AzureFunctionsInvocationTrace2021` (exact arrival timestamps via `end_timestamp - duration` and durations) with heterogeneous function memory footprints sampled from `AzureFunctionsDataset2019` (e.g., `128 MB`–`2 GB` tiers), plus synthetic `5×–20×` flash-crowd bursts, `1.5×–3×` RAM oversubscription, and `10–500+` worker scaling sweeps.
- **Required metrics:** `p50`/`p99`/`p99.9` end-to-end latency, cold-start rate (%), OOM count & admission-rejection rate, forced-eviction rate, RAM-utilization CV & request-count CV, `p50`/`p99`/`p99.9` scheduler decision latency, and throughput per Go core.

## 6. Go Engineering & Performance Guidelines

- **Simulator determinism:** `pkg/sim` must use an injected virtual `Clock` and explicit seeded `math/rand/v2` instances per run. **Never** call `time.Now()` or unsynchronized global RNG inside simulator logic—all 9 policies must replay identical seeds and arrival streams identically.
- **Locking discipline:**
  - Keep shard `sync.Mutex` critical sections minimal (heap pop/push and scoreboard integer updates only).
  - **Never** perform network I/O, Docker/containerd calls, logging, or RL updates while holding a shard lock.
  - Never acquire multiple shard locks simultaneously unless using a strict ascending shard-index order.
- **Hot-path allocation guard:** Any change to `pkg/scheduler` dispatch paths (`OnArrival`, `scoreWorker`, `warmHeap`) must preserve `0 B/op` and `0 allocs/op` under `go test -bench=. -benchmem ./pkg/scheduler/...`.
- **Clean code boundaries:** Keep simulator-only helpers in `pkg/sim`, wire serialization in `pkg/proto`, and core scheduling algorithms pure in `pkg/scheduler` so they run unchanged in both simulation and Docker deployment.
- **Data & binary hygiene:** Never commit large trace datasets (`*.csv`, `*.tar.gz`), compiled binaries (`faastq-*`), or LaTeX build artifacts (`*.aux`, `*.log`, `*.out`, `*.fls`, `*.synctex.gz`). Ensure they remain in `.gitignore`.

## 7. Agent Workflow & Verification Checklist

Before starting non-trivial changes:
1. Read the target package files and check whether the change touches a hot-path invariant, `Scheduler` interface, or `docs/PROBLEM_STATEMENT.md`.
2. Keep edits tightly scoped—do not refactor unrelated baselines or rewrite docs unless asked.

Before reporting a task complete, run the relevant checks:
- **Go static & correctness checks:**
  ```bash
  go vet ./...
  go test -race ./...
  ```
- **Hot-path allocation & latency checks** (required whenever touching `pkg/scheduler/` or `pkg/coach/` telemetry):
  ```bash
  go test -bench=. -benchmem ./pkg/scheduler/...
  ```
  Verify dispatch benchmarks remain at `0 B/op` and `0 allocs/op`.
- **LaTeX proposal checks** (required whenever touching `BTEP/Reports/Proposal/btep_proposal.tex`):
  Confirm the compiled PDF stays **at or under 3 pages** with zero undefined citations or overfull layout breaks.

## 8. Git Repository Note (SHA-256)

- This repository uses Git's SHA-256 object format (`repositoryformatversion = 1`, `extensions.objectformat = sha256` in `.git/config`).
- **Never** remove or edit `objectformat = sha256` in `.git/config`.
- Use CLI `git` commands directly if IDE Git UI helpers fail with `unknown extension: objectformat`.

## 9. Hard Do-Not Rules (Quick Sanity Check)

- **Do NOT** use `faast-q` as a binary, module, or package name—always use `faastq`.
- **Do NOT** add Python or external ML frameworks/sidecars.
- **Do NOT** put raw Go code blocks in `README.md` or exceed 3 pages in `btep_proposal.tex`.
- **Do NOT** allocate heap memory, use floats, or scan all workers (`O(|W|)`) in FaaST-Q's hot dispatch path.
- **Do NOT** allow any playbook or RL exploration action to bypass `FreeRAMMB < memReqMB`.
- **Do NOT** run per-request RL inference or synchronous worker telemetry scraping on the hot path.
- **Do NOT** use closed-loop load generation or `time.Now()` inside the discrete-event simulator.

## Review guidelines

When reviewing pull requests for this repository, prioritize architectural correctness, concurrency safety, and hot-path performance invariants over formatting or style nits (which `go vet` and `gofmt` handle):

### P0 — Merge Blockers
- **Hard RAM Guardrail bypass (`pkg/scheduler/`, `pkg/worker/`):** Flag any cold-start placement path in FaaST-Q (`coldPlacePowerOfK` or worker admission) that can dispatch or start a container when `FreeRAMMB < memReqMB` (or `reservedRAM + memReqMB > RAM_max`), regardless of active `Playbook` or RL exploration state.
- **Warm-hit RAM deduction bug (`pkg/scheduler/`):** Flag if `popBestWarm()` rejects a valid warm offer based on `FreeRAMMB < memReqMB` or deducts `memReqMB` on a warm hit (warm sandboxes already hold their RAM in `UsedRAM`; only `Load` increments on warm hits).
- **Data races & cross-shard double-spending (`pkg/scheduler/`, `pkg/coach/`):** Flag any unsynchronized read/write to shared worker scoreboard state across shards, lock-ordering cycles across shard mutexes, or network/I/O/logging/RL work performed while holding a shard mutex. Cold-start RAM reservation must remain atomic via bit-packed `atomic.Uint64` CAS.
- **Hot-path heap allocations, float math, or `O(|W|)` scans (`pkg/scheduler/`):** Flag any allocation, float arithmetic, reflection, interface boxing, stop-the-world heap rebuild, or `O(|W|)` cluster scan introduced into FaaST-Q's hot dispatch path (`OnArrival`, `scoreWorker`, `warmHeap`). (`O(|W|)` scans are permitted only in static baseline schedulers such as Least-Loaded or Vanilla Hiku.)
- **Simulator non-determinism or closed-loop load (`pkg/sim/`, `cmd/sim/`):** Flag any use of `time.Now()`, `time.Sleep()`, unsynchronized global RNG, or closed-loop arrival coupling inside simulator logic; arrivals must be strictly open-loop and bit-for-bit reproducible for a given seed.
- **Non-Go runtime or external DB/ML dependencies:** Flag any Python runtime/scripts, ML inference sidecars, external databases/Redis, or third-party dependencies added to `pkg/scheduler/` or `pkg/coach/` (stdlib-only).
- **Repo hygiene & Git SHA-256 integrity:** Flag any committed trace datasets (`data/`, `*.csv` outside tiny `<20 KB` test fixtures, `*.tar.gz`, `*.rar`), compiled binaries (`faastq-*`), LaTeX build artifacts, or edits to `.git/config` `objectformat = sha256`.

### P1 — High-Signal Checks
- **Naming & contract alignment:** Flag any use of `faast-q` instead of `faastq` in Go packages, binaries, module paths, or flags, or any divergence from the unified 4-method `Scheduler` interface (`OnArrival`, `OnWorkerOffer`, `OnWorkerEvict`, `OnWorkerStatus`).
- **Scoreboard drift & lazy invalidation (`DD-04`):** Verify `OnWorkerOffer` saturating-decrements predicted `Load`, `OnWorkerEvict` credits `EvictEvent.MemMB` (clamped at `TotalRAMMB`) without bumping `WorkerEpoch`, and `WorkerEpoch++` is reserved for worker crash/timeout/resync.
- **Coach RL update guardrails (`pkg/coach/`):** Verify Coach skips RL updates when window samples `< 30`, down-weights truncated tripwire windows, and never performs per-request RL worker selection.
- **Documentation constraints:** Flag raw Go code blocks added to `README.md`, broken relative links in `docs/`, or edits that push `BTEP/Reports/Proposal/btep_proposal.tex` over 3 pages.
- **Tests & benchmarks:** For changes to `pkg/scheduler/`, `pkg/coach/`, `pkg/sim/`, or `pkg/worker/`, check that race-safe unit tests cover edge cases and that hot-path changes keep `0 B/op`, `0 allocs/op` benchmarks intact.
