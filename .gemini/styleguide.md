# FaaST-Q (`faastq`) Code Review Style Guide

Review pull requests against FaaST-Q's architectural invariants, Go performance guardrails, and evaluation rigor (see `AGENTS.md` for full context).

## 1. Naming & Pure-Go Discipline
- Always use `faastq` for module paths, binaries (`faastq-scheduler`, `faastq-worker`, `faastq-sim`), package imports, and flags. Flag any occurrence of `faast-q` in code, module paths, or CLI names as **HIGH**.
- Keep the repository **100% pure Go**. Flag any introduction of Python, PyTorch, TensorFlow, ONNX runtimes, Redis, external databases, or ML inference sidecars as **CRITICAL**.
- `pkg/scheduler/` and `pkg/coach/` must use the **Go standard library only** (zero third-party dependencies, no Kubernetes/Docker client imports inside `pkg/`).

## 2. Fast-Path Player Invariants (`pkg/scheduler/`)
- **Zero-allocation hot path:** Flag anything on `OnArrival`, `scoreWorker`, or `warmHeap` that risks heap allocations, `container/heap` `any` interface boxing, map allocations, reflection, or floating-point math inside `scoreWorker` (target: `0 B/op`, `0 allocs/op`, `~1–5 µs`).
- **Pointer-free (`noscan`) structs:** Core hot-path types (`Request`, `Decision`, `OfferEvent`, `EvictEvent`, `WorkerStatus`, `WorkerState`, `WarmOffer`) must remain pointer-free (no `string`, `time.Time`, pointers, slices, maps, or interfaces).
- **Non-overridable RAM guardrail:** No playbook, exploration step, or fallback may bypass `FreeRAMMB >= MemReqMB` in FaaST-Q. Flag any violation as **CRITICAL**.
- **No `O(|W|)` cold scans in FaaST-Q:** FaaST-Q's cold-start fallback must use constant-time Power-of-`k` (`pb.ColdK`). Global `O(|W|)` scans belong strictly in static baselines (e.g., Vanilla Hiku, Least-Loaded, Greedy Packing).
- **Bounded lazy maintenance:** Never perform stop-the-world heap rebuilds on evictions or playbook swaps; enforce `WorkerEpoch` lazy deletion and bounded `PlaybookEpoch` re-scoring (`maxRescoreSteps = 4`).

## 3. Concurrency & Locking Discipline
- Keep `sync.Mutex` critical sections minimal (in-memory heap and integer scoreboard updates only).
- **Never** perform network I/O, Docker/containerd calls, logging, file I/O, or RL updates while holding a shard lock. Flag as **CRITICAL**.
- Never acquire multiple shard locks simultaneously unless in strictly ascending shard-index order.
- Ensure all code passes `go test -race ./...`.

## 4. Slow-Loop Coach Invariants (`pkg/coach/`)
- RL updates must never run per-request on the hot path; Coach updates run strictly on the slow loop (`60s` tick + `5s` / `>25%` jump tripwire).
- Skip RL updates when window sample count `< 30`, and down-weight truncated tripwire windows.
- Playbook swaps must publish immutable `Playbook` structs via `atomic.Pointer[Playbook]`.
- Keep all exploration deterministic via explicit seeded `math/rand/v2` instances.

## 5. Discrete-Event Simulator & Evaluation Rigor (`pkg/sim/`)
- **Strict determinism:** Flag any call to `time.Now()`, `time.Since()`, or package-global RNG inside `pkg/sim/` as **HIGH**. All time must come from the injected virtual `Clock`, and all randomness from explicit seeded `math/rand/v2`.
- **Open-loop load generation only:** Flag any closed-loop VU sleep loop that hides queueing delays / coordinated omission as **HIGH**.
- Keep simulator-only helpers inside `pkg/sim/` and core scheduling policies pure inside `pkg/scheduler/`.

## 6. Documentation & Repository Hygiene
- `README.md` must stay conceptual — flag any raw Go code blocks added to `README.md`.
- `BTEP/Reports/Proposal/btep_proposal.tex` must stay at or under 3 pages.
- Flag committed trace datasets (`*.csv`, `*.tar.gz`), compiled binaries (`faastq*`), or LaTeX build artifacts (`*.aux`, `*.log`, `*.out`, `*.fls`, `*.synctex.gz`).
