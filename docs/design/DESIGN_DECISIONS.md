# FaaST-Q Design Decisions & Architecture Diagrams

This document maintains the visual architecture diagrams and key engineering design decisions for **FaaST-Q** (`faastq`), complementing [README.md](../../README.md) and [PROBLEM_STATEMENT.md](../PROBLEM_STATEMENT.md).

---

## 1. Architecture Diagrams

### 1.1 Two-Speed "Player–Coach" System Architecture

Macro cluster flow alongside zoomed-in views of `faastq-scheduler` (fast-path Player + slow-loop RL Coach) and `faastq-worker` (cgroup memory pool, priority evictor, and sandbox pool).

![FaaST-Q Two-Speed Player–Coach Architecture](diagrams/design.png)

- **Editable draw.io source:** [design.drawio](diagrams/design.drawio)

### 1.2 Pull-Based Operational Scheduling Model (`F1`, `F4`, `F3` Walkthrough)

Step-by-step operational view contrasting FaaST-Q against static hash tables and Vanilla Hiku (`dequeue` from RAM-aware `[]WarmOffer` min-heaps, `Power-of-k` + `Hard RAM Guardrail` on cold miss `F4`, and async `enqueue` via `OFFER` / `EVICT`).

![FaaST-Q Pull-Based Operational Model](diagrams/pull_model.png)

- **Editable draw.io source:** [pull_model.drawio](diagrams/pull_model.drawio)

### 1.3 Routing Across Core Serverless Scenarios (Uniform, Flash Burst, Tight RAM)

Side-by-side comparison of **Hash-Based (CH-BL)**, **Vanilla Hiku**, and **FaaST-Q** across uniform load, skewed flash bursts (`F3 × 6`), and heterogeneous tight-RAM arrivals (`F4 = 2 GB` when `W1` only has `1 GB` free).

![FaaST-Q Scenarios Comparison](diagrams/scenarios_comparison.png)

- **Editable draw.io source:** [scenarios_comparison.drawio](diagrams/scenarios_comparison.drawio)

### 1.4 Zero-Allocation Playbook Swap & Bounded Lazy Heap Re-Scoring

Shows how the slow-path RL Coach atomically publishes `Epoch = 2` via `atomic.Pointer[Playbook]` while `popBestWarm()` applies two-level lazy deletion (`WorkerEpoch` + per-`(fnID, workerID)` idle count), enforces the warm spillover load guardrail (`0` RAM deduction on warm reuse), bounds `PlaybookEpoch` re-scoring to `maxRescoreSteps = 4`, and enforces the Hard RAM Guardrail (`FreeRAMMB >= memReqMB`) on the cold Power-of-$k$ path.

![Zero-Allocation Playbook Swap and Lazy Heap Re-Scoring](diagrams/lazy_heap_swap.png)

- **Editable draw.io source:** [lazy_heap_swap.drawio](diagrams/lazy_heap_swap.drawio)

### 1.5 Two-Level Dynamic Keep-Alive TTL & Worker Memory Lifecycle

Illustrates how `faastq-worker` multiplies its local per-function IAT histogram (`localTTL(f)`) by the Coach's `pb.TTLScale` (`0.4×` to `1.5×`) and enforces cgroup memory caps via priority eviction (`OFFER` → TTL / pressure → `EVICT`).

![Two-Level Dynamic Keep-Alive TTL Lifecycle](diagrams/dynamic_ttl_lifecycle.png)

- **Editable draw.io source:** [dynamic_ttl_lifecycle.drawio](diagrams/dynamic_ttl_lifecycle.drawio)

### 1.6 Kubernetes Split Deployment (Single Coach Pod + Sharded Player `StatefulSet`)

Shows the Kubernetes control-plane / data-plane split (`DD-10`): an **Envoy Proxy** L7 gateway (`RING_HASH` / `MAGLEV`, `128` virtual nodes on `X-Function-ID`, strict `1 function → 1 Player` ownership) routing arrivals to sharded Player pods (`StatefulSet` with `/readyz` warm-up gate), a single auto-restarted Coach pod persisting its 36-cell Q-table to a Kubernetes `ConfigMap` (`< 1 KB` JSON, zero DB), additive `SlowdownHistogram` aggregation, consistent-hash `OFFER`/`EVICT` signaling with ring-change diff replay, and worker-side `REJECT_RAM_FULL` protection.

![FaaST-Q Kubernetes Split Deployment](diagrams/k8s_split_deployment.png)

- **Editable draw.io source:** [k8s_split_deployment.drawio](diagrams/k8s_split_deployment.drawio)

### 1.7 Kubernetes Fault Tolerance & Recovery Flows

Walks through three resilience scenarios under `DD-10`: (A) Coach pod crash and Kubernetes auto-restart with zero Player dispatch downtime, (B) worker heartbeat timeout lazy cleanup and Player pod crash/failover via Envoy `RING_HASH` virtual nodes + `< 5 ms` worker diff-replay + `/readyz` warm-up re-entry, and (C) concurrent cross-Player cold-start admission protection via worker-side `REJECT_RAM_FULL` NACK + single Power-of-$k$ retry.

![FaaST-Q Kubernetes Fault Tolerance and Recovery Flows](diagrams/k8s_fault_recovery.png)

- **Editable draw.io source:** [k8s_fault_recovery.drawio](diagrams/k8s_fault_recovery.drawio)

---

## 2. Architecture Decision Log

### DD-01: 100% Pure Go Across Control Plane, Worker, and Simulator
- **Decision:** Implement `faastq-scheduler`, `faastq-worker`, and `faastq-sim` entirely in Go with no Python, PyTorch, TensorFlow, Redis, or external ML inference sidecars.
- **Rationale:** Keeps hot-path dispatch in-memory (`~1–5 µs`), avoids cross-process RPC/IPC latency on scheduling decisions, and enables single-binary deployment and shared `Scheduler` interface execution across simulation and Docker/containerd.

### DD-02: Two-Speed "Player–Coach" Separation
- **Decision:** Strictly decouple per-request dispatch (**The Player**, fast path) from reinforcement learning (**The Coach**, slow path on a `60s` tick with a `5s` / `>25%` delta tripwire).
- **Rationale:** Running RL inference per invocation adds millisecond overhead and risks OOMs during exploration. Publishing immutable `Playbook` structs via `atomic.Pointer[Playbook]` gives the Player a wait-free single-pointer read per arrival.

### DD-03: Sharded Pull-Based Hot Path (`shards[fnID % K]`), Atomic Scoreboard & Fixed-Point Scoring
- **Decision:** Partition per-function `[]WarmOffer` binary min-heaps across `K` shards indexed by `fnID % K`, each guarded by a short-held `sync.Mutex`, using pointer-free value structs (`WorkerState`, `WarmOffer`) and integer fixed-point arithmetic (`0 B/op`, `0 allocs/op`).
  - **Cross-shard scoreboard synchronization:** Back the shared `workers[]` scoreboard with per-worker atomic slots—bit-packing `(Load uint32, FreeRAMMB uint32)` into a single `atomic.Uint64` alongside `epoch atomic.Uint64` and `totalRAMMB atomic.Uint64`. A single lock-free CAS atomically verifies and reserves `(Load, FreeRAMMB)` across shards with `0 allocs/op`, zero cross-shard lock contention, and zero `-race` hazards.
  - **Commensurate fixed-point scoring (`scoreWorker`):** Normalize both `Load` and `usedRAMRatio` onto the same `0..1000` integer scale (`loadNorm = min(1000, Load * 1000 / max(1, pb.SpilloverLoadThresh))`) before applying `pb.CPUWeight` and `pb.RAMWeight`, so CPU and RAM weights have genuine comparable authority across all 4 playbooks.
- **Rationale:** Eliminates global scheduler lock contention while preserving exact min-heap ordering across `10–500+` workers without heap-allocating lock-free list/tree nodes, and prevents double-spending `FreeRAMMB` across concurrent shards.
- **Tradeoff Noted:** Under an extreme single-function hot spot (100% of arrivals hitting one `fnID`), requests for that function serialize on one shard mutex. If `testing.B` benchmarks show single-`fnID` lock contention, the warm queue can be swapped for a lock-free `[W/64]atomic.Uint64` worker bitmask while keeping the same bit-packed CAS `WorkerState` scoreboard.

### DD-04: Bounded Lazy Heap Maintenance (Two-Level Invalidation & `PlaybookEpoch`)
- **Decision:** Never run stop-the-world heap rebuilds on worker evictions, failures, or playbook swaps. Use two-level lazy invalidation alongside bounded re-scoring:
  - **Worker-wide `WorkerEpoch`:** Stored in `WorkerState` and stamped into `WarmOffer`; bumped **only** on worker failure/heartbeat timeout or reconnect resync so dead-worker offers are discarded in `O(1)`.
  - **Per-`(fnID, workerID)` idle offer count (inside `shards[fnID % K]`):** Incremented on `OnWorkerOffer` and decremented (clamped at `0`) on `OnWorkerEvict` or accepted warm dispatch. `popBestWarm()` lazily discards any offer whose idle count is `0`, ensuring evicting `fnB` on worker `w` never falsely invalidates `fnA`'s warm offer on `w` and supporting multiple warm sandboxes of the same function on one worker.
  - **Bounded `PlaybookEpoch` re-scoring:** Capped at `maxRescoreSteps = 4` lazy re-scores per `OnArrival`.
- **Rationale:** Amortizes scoring weight shifts across arrivals, eliminates cross-function false cold starts under single-function evictions, and guarantees bounded hot-path tail latency (`~1–5 µs`).

### DD-05: Non-Overridable Cold-Path Hard RAM Guardrail & Drift-Bounded Predicted Scoreboard
- **Decision:**
  - **Warm path (`popBestWarm`):** Because an idle warm sandbox's `memReqMB` is already counted inside the worker's `UsedRAM` (reusing it allocates `0` additional RAM), `popBestWarm` gates strictly on worker liveness (`offer.WorkerEpoch == w.Epoch && TotalRAMMB > 0`), per-`(fnID, workerID)` idle count `> 0`, and `Load < pb.SpilloverLoadThresh`. Accepted warm dispatches atomically increment `Load` (`+1`) with `0` RAM deduction, avoiding false rejections on warm memory-full workers.
  - **Cold path (`coldPlacePowerOfK`):** Enforce `FreeRAMMB >= memReqMB` unconditionally via atomic CAS before every cold dispatch, optimistically reserving `memReqMB` and incrementing `Load` before container boot finishes (rejecting with `RejectInsufficientRAM` if no candidate fits).
  - **Bounded inter-heartbeat drift:** Keep predicted state accurate between periodic `STATUS` heartbeats by saturating-decrementing `Load` (`max(0, Load-1)`) on `OnWorkerOffer` and crediting `EvictEvent.MemMB` (clamped to `TotalRAMMB`) on `OnWorkerEvict`, then reconciling ground truth asynchronously on `OnWorkerStatus`.
- **Rationale:** Directly addresses Hiku's RAM-blind `Load(w)` proxy and reactive eviction, prevents burst herding onto booting workers and false warm rejections on full warm pools, and targets `0` worker OOMs regardless of RL exploration.

### DD-06: Constant-Time `Power-of-k` Cold-Start Fallback
- **Decision:** Replace Hiku's global $O(|W|)$ least-connections scan on cold misses with constant-time Power-of-$k$ random sampling (`pb.ColdK` $\in \{2, 4\}$) filtered by the Hard RAM Guardrail (`FreeRAMMB >= memReqMB`), using a deterministic wait-free SplitMix64 RNG (`atomic.Uint64` counter) for `0 allocs/op` parallel dispatch.
  - **`PackAtLowLoad` rule:** When `pb.PackAtLowLoad == true`, prefer eligible candidates with `Load < pb.SpilloverLoadThresh/2` ordered by *higher* `usedRAMRatio` (tight bin-packing to preserve whole-node headroom for large functions); otherwise minimize `scoreWorker`.
  - **Bounded retry:** Sample up to `2*k` probes (still strictly $O(1)$) if initial random probes hit full or dead workers before returning `RejectInsufficientRAM`.
- **Rationale:** Keeps cold-start overhead $O(1)$ as clusters scale from `10` to `500+` workers and prevents simultaneous cold bursts from herding onto a single globally least-loaded node.

### DD-07: Compact `9 × 4` RL State–Action Space & Bounded Playbooks
- **Decision:** Discretize cluster telemetry into `3` `RAMLevel` buckets (`<50%`, `50–75%`, `>=75%`) $\times$ `3` `TrafficRegime` buckets (`Steady`, `Rising`, `Bursty`) = `9` states, selecting among `4` pre-validated immutable `Playbook` presets (`Warm-First`, `Balanced`, `Memory-Tight`, `Burst-Spread`). Expose a pluggable `Learner` interface supporting `DiscountedUCB` (v1), constant-$\alpha$ `QLearner` with warm-start priors (v2), and `RuleBasedSwitcher`.
- **Rationale:** A `36`-cell table converges online in minutes without offline training datasets. Down-weighting truncated tripwire windows (and skipping updates when `windowSamples < 30`) prevents noisy `p99Slowdown` estimates from poisoning Q-values.
- **Rationale Behind Hardcoded Playbook Values:**
  Discretizing into 4 corner-case archetypes spans the four primary operating regimes of a fixed-RAM FaaS cluster without exposing raw continuous knobs to online RL exploration. Each parameter is anchored to worker physics (`C_w = 4` default vCPU slots, `150–1200 ms` cold boot, `0..1000` normalized `ScoreWorker`) and serverless literature:
  - **`TTLScale` (`1.5×`, `1.0×`, `0.4×`, `0.8×`) & `BaseTTL` (`90s`, `45s`, `15s`, `30s`):** `Balanced` (`1.0×` / `45s`) sits between aggressive reclamation and long static cloud keep-alives (5–15 min) that inflate idle RAM waste under Azure's heavy-tailed inter-arrival times (Shahrad et al., ATC '20). `Warm-First` (`1.5×` / `90s`) captures 1–2 min periodic invocations when RAM is plentiful (`<50%`); `Memory-Tight` (`0.4×` / `15s`) cuts retention by 60% under `>=75%` RAM to drain idle sandboxes via normal TTL before forced eviction or rejection (`WMT` reduction); `Burst-Spread` (`0.8×` / `30s`) slightly shortens keep-alive so extra replicas spawned during flash crowds decay promptly after the spike. (`Decision.TTLScale` is the sole wire multiplier applied to each worker's per-function IAT histogram; `BaseTTL` is fallback/documentation.)
  - **`CPUWeight : RAMWeight` (`4:1`, `5:5`, `3:10`, `10:4` on commensurate `0..1000` scale):** Because `ScoreWorker` normalizes both `Load` and `usedRAMRatio` onto `0..1000`, the ratio directly controls dominance. `Warm-First` (`4:1` = 80/20) focuses on low CPU load when RAM is abundant while keeping a 20% RAM tie-breaker; `Balanced` (`5:5` = 50/50) is the neutral ablation baseline; `Memory-Tight` (`3:10` ≈ 23/77) enforces >3:1 RAM dominance to protect contiguous headroom for `1–2 GB` functions; `Burst-Spread` (`10:4` ≈ 71/29) steers spike arrivals away from building `G/G/C_w` CPU queues while retaining 29% RAM awareness.
  - **`ColdK` (`2`, `2`, `2`, `4`):** Grounded in Mitzenmacher's Power-of-Two Choices (`k = 2`), which achieves exponential max-load reduction over random placement at `O(1)` cost (`<= 4` bounded probes). Raised to `4` (up to `8` probes) exclusively in `Burst-Spread` to break flash-crowd herding and locate uncongested RAM-eligible workers quickly without reverting to Hiku's `O(|W|)` global scan.
  - **`PackAtLowLoad` (`true`, `true`, `false`, `false`):** Enabled in `Warm-First` and `Balanced` so light-load cold starts (`Load < SpilloverLoadThresh/2`) bin-pack onto partially used nodes—preserving whole-node RAM headroom for large functions (inspired by Hermod, SoCC '22). Disabled in `Memory-Tight` (packing near capacity triggers evictions/rejections) and `Burst-Spread` (packing amplifies CPU queueing jitter).
  - **`SpilloverLoadThresh` (`12`, `8`, `8`, `4`):** Calibrated as multiples of the default per-worker vCPU budget (`C_w = 4` slots). `Burst-Spread` (`4 = 1× C_w`) spills immediately once all vCPU slots are busy, capping local FIFO queueing and driving reactive horizontal replication (`DD-08`); `Balanced` & `Memory-Tight` (`8 = 2× C_w`, matching `HermodHybrid`'s `T_high = 8`) tolerate brief warm queueing (~10–50 ms) over paying a `150–1200 ms` cold boot; `Warm-First` (`12 = 3× C_w`) maximizes warm reuse under steady, low-RAM-pressure traffic.
  - *Empirical calibration:* These presets are domain-grounded operating points rather than universal constants; Phase 5 ablations (`#17`–`#19`) validate sensitivity using `PlaybookStore.SwapCustom` across Azure traces and cluster scales.

### DD-08: Reactive Popular-Function Replication & Dynamic Two-Level TTL (Approach A)
- **Decision:**
  - **Multi-container scaling:** Scale popular functions across workers reactively using `pb.SpilloverLoadThresh` + `pb.ColdK` + `pb.TTLScale` (Approach A), rather than adding proactive per-function `PREWARM` replica targets from RL.
  - **Dynamic TTL:** Combine each worker's per-function inter-arrival time (IAT) adaptive keep-alive histogram (`pkg/worker`) with the Coach's cluster-wide `pb.TTLScale` carried in `Decision` (plus priority eviction under local RAM pressure).
- **Rationale:** Avoids exploding the RL action space or wasting memory on speculative pre-warming (`WMT`), keeps `pkg/proto` minimal (`DISPATCH`, `OFFER`, `EVICT`, `STATUS`), and preserves per-function retention intelligence while allowing instant cluster-wide tightening (`0.4×` in `Memory-Tight`) or loosening (`1.5×` in `Warm-First`).

### DD-09: Function Abstraction & Open-Loop Evaluation Discipline
- **Decision:** Represent each serverless function (`fnID`) as a memory-capped Docker/containerd image in `faastq-worker` and as a trace-driven workload record (`memReqMB` `128 MB–2 GB` + duration) in `faastq-sim`. Evaluate all 9 policies behind a single `Scheduler` interface (`OnArrival`, `OnWorkerOffer`, `OnWorkerEvict`, `OnWorkerStatus`) using **open-loop** arrivals (`AzurePublicDataset` + `5×–20×` synthetic bursts).
- **Rationale:** Ensures identical scheduler code runs in simulation and on real cgroups, while open-loop arrivals expose true queueing tail latency (`p99`, `p99.9`) without closed-loop coordinated omission.

### DD-10: Fault-Tolerant Split Deployment (Single Coach Pod + Sharded Player Pods) & Zero-DB Persistence
- **Decision:**
  - **Dual deployment modes (`faastq-scheduler --mode=standalone | player | coach`):** Keep `pkg/scheduler` and `pkg/coach` pure and transport-agnostic so `faastq-sim` and local Docker testbeds run in-process (`standalone`), while Kubernetes deployments run a **single auto-restarted Coach pod** (`Deployment`, `replicas: 1`) paired with **$N$ horizontally sharded Player pods** (`StatefulSet` behind a Headless Service).
  - **Envoy L7 Gateway (`RING_HASH` / `MAGLEV`, `128` virtual nodes) & strict single-owner invariant:** Front the Player `StatefulSet` with **Envoy Proxy** (chosen over open-source NGINX because Envoy natively supports `RING_HASH` / `MAGLEV`, active health checks/outlier detection, gRPC/HTTP2, and dynamic Kubernetes `EndpointSlice`/Headless DNS resolution without connection-dropping reloads or paid NGINX Plus). Envoy hashes on `X-Function-ID` (`fnID`) so each function resides with **strictly one owning Player pod** (`1 function → 1 Player`, preserving unfragmented warm-offer heaps). Hot shards scale horizontally by adding Player pods (splitting ring arcs so only `~1/N` functions migrate), while individual functions scale vertically up to ~500k–1M+ RPS on their owning Player.
  - **Consistent-hash failover, `/readyz` warm-up gate & soft-state worker diff-replay (why `warmHeap` is never persisted):** Do **not** persist `warmHeap` to Redis/DB—warm queues mutate at microsecond cadence and go stale within seconds, whereas workers hold live ground truth (`~10–100` idle sandboxes `≈ 2.4 KB`).
    - When a Player pod (`P0`) dies, Envoy ejects it (~1–2s) and spreads `P0`'s functions evenly across all surviving Players (`P1..P_{N-1}`) via `128` virtual nodes (no single-pod cascade). Surviving Players already hold every worker's live `FreeRAMMB` and `Load` from broadcast `STATUS` heartbeats (`0 ms` RAM-guardrail blind window).
    - Workers watch the ready Player ring, diff old vs. new owners on membership changes, and replay `OFFER`s only for migrated idle sandboxes (`< 5 ms`) followed by an authoritative `STATUS` frame.
    - When a new or restarted Player pod starts, its `/readyz` Readiness Probe stays unready until it receives its initial worker `STATUS` + `OFFER` sync (~1s), preventing Envoy from routing traffic to an empty scoreboard.
  - **Zero-DB Coach persistence:** Checkpoint the tiny `9 × 4 = 36` cell Coach state (`< 1 KB` JSON) on each `60s` slow tick via a deployment-layer `CoachStateStore` (`cmd/scheduler`), backed by atomic local file writes (`coach_state.json`) or a Kubernetes `ConfigMap` (`faastq-coach-state`). Fall back safely to warm-start priors if missing or corrupt.
  - **Exact cross-Player telemetry aggregation:** Player pods ship fixed-bucket `SlowdownHistogram` counts and counters (`WindowStats`) to the Coach pod on the `5s`/`60s` cadence. The Coach sums bucket arrays to compute exact cluster-wide `p99Slowdown` (never averaging per-pod percentiles) and distributes one coherent `PlaybookID` + `Epoch` so every Player performs a wait-free `atomic.Pointer[Playbook]` swap.
  - **Worker heartbeat failure detection:** Missed worker `STATUS` heartbeats trigger `WorkerEpoch` increment + `TotalRAMMB = 0` & `FreeRAMMB = 0`, lazily discarding stale `WarmOffer` entries and skipping dead workers on both warm and cold paths without stop-the-world scans.
  - **Worker-side final RAM admission check (`REJECT_RAM_FULL`):** To preserve the `0` worker OOM invariant when independent sharded Player pods make concurrent cold-start placements onto the same worker (or during a brief ~100–500 ms ring-handoff window), `faastq-worker` enforces a local atomic RAM reservation check and NACKs over-budget dispatches (`REJECT_RAM_FULL`), triggering a single Power-of-$k$ retry on the Player.
  - **Consistent-hash worker signaling:** In split multi-player mode, `faastq-worker` routes `OFFER(fnID)` / `EVICT(fnID)` to `ring(fnID)` (`128` virtual nodes matching Envoy) and broadcasts lightweight `STATUS` heartbeats to all $N$ ready Player pods.
- **Rationale:** Preserves `0 B/op`, `0 allocs/op`, `1–5 µs` hot-path dispatch and avoids introducing any external database or Redis dependency. Gives Kubernetes automatic self-healing for both Coach and Player pods with near-zero dispatch disruption while keeping cluster-wide `RAMLevel`, `TrafficRegime`, and `TTLScale` coherent across sharded Players.
