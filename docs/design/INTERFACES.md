# FaaST-Q Interfaces — Plain-English & Contract Guide

This document describes the **4 core interfaces** in **FaaST-Q** (`faastq`) — the clean "plug sockets" that let different schedulers, learners, clocks, and container engines swap in and out without rewriting the rest of the system.

It complements [DATA_STRUCTURES.md](DATA_STRUCTURES.md), [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md), and [EVALUATION_METHODOLOGY.md](../EVALUATION_METHODOLOGY.md).

---

## Why Only 4 Interfaces?

A good interface acts like a **wall outlet**: as long as a plug fits the socket, you can swap a toaster for a blender without rewiring the house.

FaaST-Q intentionally keeps its interface count tiny (just **4**):
- Fewer abstractions mean simpler code and easier debugging.
- The fast dispatch path (`OnArrival`) avoids unnecessary interface boxing so it stays at **`0 B/op`, `0 allocs/op`**.
- The exact same scheduler code runs unchanged in both the simulator and the live Docker cluster.

---

## How the 4 Interfaces Connect

```text
  pkg/sim (sim.Clock)                 cmd/scheduler + cmd/worker
       │                                      │
       ▼                                      ▼
  ┌──────────────────  scheduler.Scheduler  ──────────────────┐
  │  OnArrival │ OnWorkerOffer │ OnWorkerEvict │ OnWorkerStatus │
  └───────────────────────────┬───────────────────────────────┘
                              │
          ┌───────────────────┴───────────────────┐
          ▼                                       ▼
  5 Static Baselines                       FaaSTQScheduler (Player)
  (CH-BL, Least-Loaded,                      ▲ atomic.Pointer[Playbook]
   Greedy, Hermod, Hiku)                     │
                                           Coach (60s + 5s tripwire)
                                             │
                                             ▼
                                       coach.Learner
                            (RuleBased | DiscountedUCB | QLearner)

  faastq-worker Daemon ──► worker.Runtime (DockerRuntime | MockRuntime)
```

---

## 1. `scheduler.Scheduler` — The Order Host Contract

- **Package:** `pkg/scheduler` (defined in Issue `#2`)
- **Kitchen analogy:** The **job description** for the order host — how they accept tickets, hear "pan ready!", hear "pan put away!", and read check-in sheets.
- **Why it matters:** Every single policy we test — all **5 static baselines** and all **4 FaaST-Q variants** — plugs into this exact same socket. That guarantees 100% fair, apples-to-apples testing in both simulation and Docker.

### Contract

```go
type Scheduler interface {
    // Hot path: pick a worker for an incoming request (or reject it).
    // Must be safe to call concurrently from many goroutines.
    // FaaST-Q target: ~1-5 µs, 0 B/op, 0 allocs/op, no network I/O.
    OnArrival(req Request) Decision

    // Async: a worker advertises an idle warm sandbox for a function.
    OnWorkerOffer(ev OfferEvent)

    // Async: a worker cooled down or force-evicted an idle sandbox.
    OnWorkerEvict(ev EvictEvent)

    // Async: a worker reports actual load and free RAM to fix scoreboard drift.
    OnWorkerStatus(st WorkerStatus)
}
```

### Example Flow
1. `OnArrival(Dish #7, 512 MB)` → returns `Decision{workerID: 3, isWarm: true, ttlScale: 1.0}`
2. Station #3 finishes later and calls `OnWorkerOffer(worker=3, fn=7, epoch=12)`
3. Later, RAM fills up and Station #3 calls `OnWorkerEvict(worker=3, fn=7, epoch=13)`
4. Periodically, Station #3 calls `OnWorkerStatus(worker=3, load=2, freeRAM=3072)`

### Rules & Guarantees
- **Thread-safe:** All 4 methods may run concurrently across goroutines.
- **Fast hot path:** In FaaST-Q, `OnArrival` never does network I/O, disk I/O, logging, RL updates, or full-cluster `O(|W|)` scans.
- **Pointer-free messages:** `Request`, `Decision`, `OfferEvent`, `EvictEvent`, and `WorkerStatus` are plain value structs (`noscan`) to avoid garbage-collection pauses.
- **Built-in TTL hint:** `Decision` carries `TTLScale` so the scheduler passes the Coach's keep-alive guidance without needing an extra side channel.

### Implementations (9 Total)
- **5 Static Baselines:**
  1. `CHBLScheduler` (`c = 1.25`)
  2. `LeastLoadedScheduler`
  3. `GreedyPackingScheduler`
  4. `HermodHybridScheduler` (`T_high = 8`)
  5. `VanillaHikuScheduler` (Algorithm 1)
- **4 FaaST-Q Variants:**
  6. `FaaSTQScheduler` + fixed `PlaybookBalanced`
  7. `FaaSTQScheduler` + `RuleBasedSwitcher`
  8. `FaaSTQScheduler` + `DiscountedUCB`
  9. `FaaSTQScheduler` + `QLearner`

---

## 2. `coach.Learner` — The Strategy Brain Contract

- **Package:** `pkg/coach` (defined in Issue `#10`)
- **Kitchen analogy:** Different **manager styles** following the exact same routine — check how the last minute went, update your notes, and pick the next game-plan card.
- **Why it matters:** Lets us swap *if/else rules*, a *bandit*, and *Q-learning* into the exact same Coach loop to prove experimentally whether learning actually beats fixed rules.

### Contract

```go
type Learner interface {
    // Update learns from taking `prevAction` in `prevState`, observing `reward`
    // in [-1, 0], and landing in `nextState`.
    // `weight` is 1.0 on full 60s ticks, or < 1.0 on truncated tripwire windows.
    Update(prevState State, prevAction PlaybookID, reward float64, nextState State, weight float64)

    // Select chooses the next Playbook card for the given discrete cluster state.
    Select(state State) PlaybookID
}
```

### Example Flow
- Kitchen state was `High RAM + Bursty` (`prevState = 8`).
- Coach had selected `Balanced` (`prevAction = 1`).
- Last window scored `reward = -0.31` and ended in `High RAM + Steady` (`nextState = 6`).
- Coach calls:
  1. `learner.Update(8, 1, -0.31, 6, 1.0)`
  2. `nextCard := learner.Select(6)` → returns `Memory-Tight` (`2`)
- Coach publishes the immutable `PlaybookMemoryTight` card via `atomic.Pointer[Playbook]`.

### Rules & Guarantees
- **Slow loop only:** Never called on incoming requests (`OnArrival`). Runs only on the `60s` tick or a `5s` tripwire wake-up (`>25%` jump in cold-start rate or RAM usage).
- **Noisy-window guard:** Coach skips `Update` entirely when a window had fewer than `30` requests so tiny samples don't poison the table.
- **Reproducible:** Any random exploration (e.g., `QLearner` ε-greedy) uses an injected seeded `math/rand/v2` instance.
- **Zero external deps:** Pure Go standard library only.

### Implementations (3 Total)
1. **`RuleBasedSwitcher`** — Hand-coded `if`/`else` logic over the 4 playbooks (`Update` is a no-op).
2. **`DiscountedUCB`** — v1 contextual bandit (`γ_ucb ≈ 0.90`) that gradually forgets stale traffic regimes.
3. **`QLearner`** — v2 constant-`α` tabular Q-learner (`α ≈ 0.20`, `γ ≈ 0.60`, `ε ≈ 0.08`) with domain-sensible warm-start priors.

---

## 3. `sim.Clock` — The Rehearsal Stopwatch Contract

- **Package:** `pkg/sim` (defined in Issue `#3`)
- **Kitchen analogy:** A **fake stopwatch** that lets us fast-forward through a whole day of orders — and replay the exact same day twice with identical timing.
- **Why it matters:** Calling the computer's real wall clock (`time.Now()`) makes simulations slow and non-reproducible. Injecting `Clock` guarantees identical replays across all 9 policies.

### Contract

```go
type Clock interface {
    // Now returns the current virtual simulation timestamp in nanoseconds.
    Now() int64
}
```

*(Inside `pkg/sim`, the concrete `virtualClock` also exposes `AdvanceTo(ts int64)` to jump straight to the next event in `eventHeap`.)*

### Example Flow
- Start of run: `clock.Now()` returns `0`.
- Next event in `eventHeap` is a request at `12_500_000 ns` (`12.5 ms`).
- Simulator calls `clock.AdvanceTo(12_500_000)`; `clock.Now()` now returns `12_500_000`.

### Rules & Guarantees
- **Strict determinism:** Zero calls to `time.Now()`, `time.Since()`, or unsynchronized global RNG inside `pkg/sim`.
- **Single source of truth:** All TTL expiry timers, cold-start boot completions, request latencies, and Coach ticks in simulation read from `Clock`.

### Implementations
- `virtualClock` — Used in `pkg/sim` and unit tests.

---

## 4. `worker.Runtime` — The Stove Hardware Contract

- **Package:** `pkg/worker` (defined in Issue `#14`)
- **Kitchen analogy:** The **cooking hardware** — our station logic (idle shelf, adaptive TTL timer, priority cleaner) works identically whether attached to a real commercial range (`Docker`) or a pretend test stove (`MockRuntime`).
- **Why it matters:** Lets us run fast, race-checked unit tests for `faastq-worker` on any laptop or CI runner without needing Docker privileges, then plug in real cgroup-capped containers for live validation.

### Contract

```go
type Runtime interface {
    // Start creates and boots a memory-capped sandbox for fnID.
    // Returns a sandbox handle ID (or error if container boot fails).
    Start(ctx context.Context, fnID uint32, memCapMB int32) (sandboxID string, err error)

    // Invoke runs one request inside an existing warm or newly booted sandbox.
    // Returns observed execution duration in milliseconds.
    Invoke(ctx context.Context, sandboxID string, payload []byte) (execMs int64, err error)

    // Stop shuts down and removes a sandbox, reclaiming its cgroup memory.
    Stop(ctx context.Context, sandboxID string) error

    // MemoryUsedMB reads current cgroup memory usage for STATUS and OOM checks.
    MemoryUsedMB(ctx context.Context, sandboxID string) (int64, error)
}
```

### Example Flow
1. Cold request arrives for `fnID = 7` (`512 MB`) → `Start(ctx, 7, 512)` returns `"sb-42"`.
2. Worker executes it → `Invoke(ctx, "sb-42", payload)` returns `118 ms`.
3. Container stays warm in `SandboxPool` until TTL expires or pressure hits.
4. Worker checks health → `MemoryUsedMB(ctx, "sb-42")` returns `410 MB`.
5. Evictor reclaims space → `Stop(ctx, "sb-42")` removes the container.

### Rules & Guarantees
- **Hard cgroup cap:** `DockerRuntime` must enforce `memCapMB` at the OS level (`cgroup` limit).
- **Safe cancellation:** Every method accepts `context.Context` for clean shutdown and timeouts.
- **Testable offline:** Unit tests run against `MockRuntime`; real Docker tests are gated behind an explicit flag (e.g., `FAASTQ_DOCKER_TESTS=1`).

### Implementations
- `DockerRuntime` — Real Docker/containerd engine with cgroup memory limits.
- `MockRuntime` — In-memory fake for fast unit and race tests.

---

## Deliberately *Not* Turned Into Interfaces

To keep the codebase simple and fast, two interactions stay concrete instead of wrapping them in extra interfaces:

- **Coach → Player strategy swap:** A shared `*atomic.Pointer[Playbook]` — one lock-free atomic read per arrival, zero indirection.
- **Player → Coach telemetry counters:** Fixed `atomic.Uint64` counters + `SlowdownHistogram` inside a concrete `Telemetry` struct — readable without holding any shard lock. *(Only add a small `TelemetryReader` interface if mock telemetry is ever needed in `Coach` unit tests.)*

*(Deployment-level adapters such as `CoachStateStore` for `coach_state.json` / Kubernetes `ConfigMap` checkpointing and split Coach/Player RPC bridges live inside `cmd/scheduler`, keeping these 4 core `pkg/` interfaces unchanged; see `DD-10` in [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md).)*

---

## Further Reading
- [DATA_STRUCTURES.md](DATA_STRUCTURES.md) — Plain-English guide to all 29 data structures (Layer 0 → Layer 3)
- [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md) — Rationale behind `DD-01`–`DD-10` and architecture diagrams
- [EVALUATION_METHODOLOGY.md](../EVALUATION_METHODOLOGY.md) — Formal rules for the 5 baselines, trace calibration, and metrics
