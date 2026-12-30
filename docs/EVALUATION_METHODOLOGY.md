# Evaluation Methodology & Baseline Specifications — FaaST-Q

This document defines the exact mathematical specifications for all 5 static baselines, the open-loop Azure trace calibration procedure, the shared worker memory physics, and every metric formula used across the `faastq-sim` discrete-event simulator and the live Docker/containerd testbed.

It complements [PROBLEM_STATEMENT.md](PROBLEM_STATEMENT.md), [README.md](../README.md), and [DESIGN_DECISIONS.md](design/DESIGN_DECISIONS.md).

---

## 1. Unified Interface & Shared Worker Physics

Every evaluated policy (all 5 static baselines and all 4 FaaST-Q variants) implements the exact same `Scheduler` interface (`OnArrival`, `OnWorkerOffer`, `OnWorkerEvict`, `OnWorkerStatus`) and runs against the **same worker memory physics** so comparisons remain fair and reproducible.

### 1.1 Worker Execution, CPU Contention & Memory States

Each worker $w \in W$ has a fixed memory ceiling $\text{RAM}_{\max}(w)$ and a fixed vCPU concurrency budget $C_w$ (e.g., $C_w = 4$ vCPUs default, matching 1 vCPU per running sandbox cap) and tracks:

- `ActiveLoad(w)` — count of currently executing requests on $w$.
- `UsedRAM(w)` — sum of memory footprints of all **busy** and **idle** sandboxes resident on $w$.
- `FreeRAM(w)` — $\text{RAM}_{\max}(w) - \text{UsedRAM}(w)$.

For an invocation of function $f$ with memory requirement $m_f$ assigned to worker $w$:

1. **Warm hit:** If $w$ holds an idle sandbox for $f$, it transitions `idle -> busy` with `0` additional RAM allocation and `0` cold-start boot delay.
2. **Cold start (RAM fits):** If no idle sandbox for $f$ exists and $\text{FreeRAM}(w) \ge m_f$, $w$ allocates $m_f$, waits for cold-start boot latency $t_{\text{cold}}(f)$, and executes.
3. **CPU queueing / contention (`G/G/C_w`):** Each worker exposes $C_w$ execution slots. When `ActiveLoad(w) > C_w`, excess requests wait in a local FIFO queue until a slot frees, so packing too many invocations onto one worker surfaces honestly as queueing tail latency (`p99`, `p99.9`). (Optional processor-sharing slowdown mode scales active service rate by $\min(1, C_w / \text{ActiveLoad}(w))$.)
4. **Cold start (RAM deficit — RAM-blind policies only):** If $\text{FreeRAM}(w) < m_f$, the worker triggers **reactive force-eviction** of idle sandboxes (oldest-idle / LRU first, or priority evictor where applicable), emitting `EVICT` notifications, until $\text{FreeRAM}(w) \ge m_f$.
    - If sufficient idle memory is reclaimed, the request proceeds as a cold start (recording the forced evictions).
    - If **even after evicting all idle sandboxes** $\text{FreeRAM}(w) < m_f$ (active sandboxes saturate RAM), the invocation triggers a **worker OOM event** (`OOMCount++`) and is **dropped immediately** (no automatic retries).
5. **Admission rejection (guardrail-enabled policies only):** Policies that check $\text{FreeRAM}(w) \ge m_f$ prior to dispatch return a `Reject` decision when no eligible worker can accommodate $m_f$. The request increments `AdmissionRejectCount` and is **dropped immediately** (no retry storm, `0` OOMs).

**Scoreboard update contract:** All policies share the same optimistic scoreboard timing in `pkg/sim`—`Load(w)` increments and (for cold starts) `memReqMB` is reserved on dispatch, then reconciled on worker completion / `STATUS` reports (configurable heartbeat interval for stale-load experiments).

> **Fairness note:** Completed-request latency percentiles (`p50`, `p99`, `p99.9`, `p99Slowdown`) are reported alongside `OOMRate` and `AdmissionRejectRate` so a policy cannot game tail latency by dropping or OOM-killing hard requests.

### 1.2 Determinism & Tie-Breaking Rules

- Every simulation run uses an injected virtual `Clock` and an explicit seeded `math/rand/v2` instance (zero `time.Now()`, `time.Since()`, or package-global RNG).
- When a policy breaks ties among indistinguishable workers (e.g., identical minimum `Load(w)`), it uses **seeded uniform random selection** rather than lowest `workerID` to prevent artificial skew toward low-indexed workers while keeping runs bit-for-bit reproducible.
- All 9 policies replay identical seeds, function memory mappings, and open-loop arrival schedules.

---

## 2. Static Baseline Specifications (5 Policies)

All baselines operate without an RL Coach and share the same post-execution idle sandbox TTL policy (`BaseTTL = 45s` unless otherwise swept) for apples-to-apples comparison against FaaST-Q's adaptive two-level TTL.

| Policy                  | Locality Mechanism               | Load Metric       | Cold Fallback        | RAM Guardrail          |
| ----------------------- | -------------------------------- | ----------------- | -------------------- | ---------------------- |
| **CH-BL** (`c = 1.25`)  | Consistent hash ring             | `Load(w)`         | Walk ring clockwise  | No (reactive)          |
| **Least-Loaded**        | None                             | `Load(w)`         | Global min `Load(w)` | No (reactive)          |
| **Greedy Packing**      | Co-tenancy via bin-pack          | Residual free RAM | Admission reject     | Yes (`FreeRAM >= m_f`) |
| **Hermod-style Hybrid** | Hash-ring affinity + warm offers | `Load(w)`         | Global min `Load(w)` | No (reactive)          |
| **Vanilla Hiku**        | Per-function `PQ_f` idle queue   | `Load(w)`         | Global min `Load(w)` | No (reactive)          |

### 2.1 Consistent Hashing with Bounded Loads (`CH-BL`, `c = 1.25`)

Based on Mirrokni, Thorup & Zadimoghaddam (SODA 2018) and the OpenLambda CH-BL baseline used in Hiku (`arXiv:2502.15534v2`):

- **Ring construction:** Place $v = 128$ virtual nodes per worker onto a `uint64` ring using a deterministic 64-bit hash of `(workerID, replicaIdx)`. Sort entries by `(ringHash, workerID)` ascending.
- **Bounded capacity:** With total cluster in-flight load $L_{\text{total}} = \sum_{w \in W} \text{Load}(w)$ and load factor $c = 1.25$:
  $$\text{cap} = \max\!\left(1,\; \left\lceil c \cdot \frac{L_{\text{total}} + 1}{|W|} \right\rceil\right)$$
- **Dispatch rule:** Hash `fnID` onto the ring and scan clockwise (skipping duplicate workers already inspected). Assign to the first distinct worker $w$ satisfying $\text{Load}(w) < \text{cap}$.
- **Wrap fallback:** If all workers satisfy $\text{Load}(w) \ge \text{cap}$, select the worker minimizing $\text{Load}(w)$ with seeded uniform random tie-breaking.
- **RAM behavior:** RAM-blind on admission; relies on worker reactive force-eviction and can OOM under oversubscription.
- **Complexity:** $O(\log(|W| \cdot v) + |W|)$ worst-case per arrival ($O(\log(|W| \cdot v))$ amortized under moderate load).

### 2.2 Least-Loaded (`LeastLoaded`)

- **Dispatch rule:** Scan all workers $w \in W$ and compute:
  $$L_{\min} = \min_{w \in W} \text{Load}(w), \qquad W_{\min} = \{w \in W : \text{Load}(w) = L_{\min}\}$$
  Select $w$ uniformly at random from $W_{\min}$ using the run's seeded RNG.
- **RAM behavior:** RAM-blind on admission; relies on worker reactive force-eviction and can OOM.
- **Locality:** None (maximizes cold starts under diverse function mixes, serving as the pure load-balance lower bound).
- **Complexity:** $O(|W|)$ per arrival.

### 2.3 Greedy Packing (`GreedyPacking`)

Serves as the **RAM-aware static bin-packing baseline** (testing whether memory-aware packing alone eliminates cold starts and tail spikes without pull queues or adaptation):

- **Eligibility filter:** $W_{\text{fit}} = \{w \in W : \text{FreeRAM}(w) \ge m_f\}$ using the scheduler's predicted scoreboard.
- **Dispatch rule:** If $W_{\text{fit}} = \emptyset$, return `Reject`. Otherwise, select workers minimizing residual free RAM (best-fit):
  $$W_{\text{best}} = \arg\min_{w \in W_{\text{fit}}} \bigl(\text{FreeRAM}(w) - m_f\bigr)$$
- **Tie-breaking:** Among $W_{\text{best}}$, choose the subset minimizing $\text{Load}(w)$, then break remaining ties uniformly at random (seeded).
- **RAM behavior:** Admission-guarded (`0` OOMs), with potential admission rejections and hot-worker CPU contention when many small functions pack onto one node.
- **Complexity:** $O(|W|)$ per arrival.

### 2.4 Hermod-style Static Hybrid (`HermodHybrid`)

A lightweight, pure-Go abstraction inspired by Hermod (Kaffes et al., SoCC 2022) combining locality-preserving affinity under normal load with overflow load balancing under spikes. _(Explicitly documented as a Hermod-style hybrid—it omits Hermod's distributed per-worker queueing and centralized early-binding daemon protocol so it fits the unified `Scheduler` interface.)_

- **Parameters:** High-load spillover threshold $T_{\text{high}} = 8$ (matching FaaST-Q's `PlaybookBalanced.SpilloverLoadThresh`) and deterministic ring affinity ordering $\text{aff}(f)$ of distinct workers clockwise from `hash(fnID)`.
- **Dispatch rule:**
    1. Scan $\text{aff}(f)$ in ring order for the first worker $w$ that currently has an advertised warm idle sandbox for $f$ **and** satisfies $\text{Load}(w) < T_{\text{high}}$. If found, dispatch to $w$ (warm locality).
    2. Otherwise (cold miss or affinity workers saturated), fall back to global least-loaded: pick uniformly at random (seeded) from $\{w \in W : \text{Load}(w) = \min_{u \in W} \text{Load}(u)\}$.
- **Tie-breaking:** Deterministic ring distance for step 1; seeded uniform random among minimum-`Load` workers for step 2.
- **RAM behavior:** RAM-blind on admission; relies on worker reactive force-eviction and can OOM.
- **Complexity:** $O(|W|)$ worst-case per arrival (global scan on overflow/cold miss).

### 2.5 Vanilla Hiku (`VanillaHiku`)

Faithful implementation of **Algorithm 1** in Akbari & Hauswirth (CCGrid 2025, `arXiv:2502.15534v2`):

- **State:** One idle priority queue $PQ_f$ per function $f$, ordered ascending by active connection count $\text{Load}(w)$ (**RAM-blind**).
- **Dispatch rule (`OnArrival`):**
    1. If $PQ_f$ is non-empty, dequeue the worker $w$ with the smallest current $\text{Load}(w)$ (breaking equal-`Load` ties FIFO by offer timestamp, then lowest `workerID`). Assign $r$ to $w$.
    2. Else (cold miss), perform a global least-connections scan:
       $$L_{\min} = \min_{w \in W} \text{Load}(w), \qquad W_{\min} = \{w \in W : \text{Load}(w) = L_{\min}\}$$
       Select $w$ uniformly at random from $W_{\min}$ (seeded RNG).
- **Offer / eviction (`OnWorkerOffer` / `OnWorkerEvict`):**
    - Each **idle sandbox instance** emits one `OFFER(w, f)` entry into $PQ_f$ (so a worker holding $n$ idle sandboxes of $f$ has $n$ entries, popped one-for-one on warm reuse).
    - On `EVICT(w, f)`: remove the first matching occurrence of $w$ from $PQ_f$.
- **RAM behavior:** RAM-blind on admission; workers force-evict idle sandboxes reactively only after $\text{UsedRAM}(w) > \text{RAM}_{\max}(w)$.
- **Complexity:** $O(\log |W|)$ on warm hit (`PQ_f` pop, using current scoreboard `Load(w)`), $O(|W|)$ on cold miss (global scan), $O(|PQ_f|)$ worst-case on direct eviction removal (or amortized $O(\log |W|)$ with lazy epoch removal preserving identical observable semantics).

### 2.6 Summary of FaaST-Q Variants (4 Policies)

For completeness, the 9-policy matrix pairs the 5 baselines above with 4 FaaST-Q configurations sharing the exact same Player (`pkg/scheduler/`):

1. `FaaST-Q (Static Balanced)` — Player with fixed `PlaybookBalanced` (isolates pull + RAM-awareness + Power-of-$k$ + guardrail).
2. `FaaST-Q (Rule-Based Switcher)` — Hand-coded `if`/`else` over the 4 playbooks (isolates switching rules vs. RL).
3. `FaaST-Q (Bandit Coach)` — `DiscountedUCB` ($\gamma_{\text{ucb}} \approx 0.90$) over the `9 × 4` table.
4. `FaaST-Q (Q-Learning Coach)` — Constant-$\alpha$ tabular `QLearner` ($\alpha \approx 0.20$, $\gamma \approx 0.60$, $\epsilon \approx 0.08$) with warm-start priors.

---

## 3. Open-Loop Azure Trace Calibration Methodology

### 3.1 Strict Open-Loop Arrival Requirement

All simulator and live cluster benchmarks use **open-loop arrival generation**:

- Requests are scheduled strictly at their target virtual/wall timestamps $t_{\text{arr}}(r)$, independent of completion times, queueing delays, or worker slowdowns.
- **Forbidden:** Closed-loop virtual-user (VU) think-time loops (e.g., `k6` sleeping `0.1–1.0s` after each response as in Hiku's evaluation), which induce **coordinated omission** and suppress true tail latency (`p99`, `p99.9`).

### 3.2 Combining Azure Datasets

FaaST-Q calibrates workloads from two public Microsoft Azure datasets (used strictly for **replay evaluation**, never offline ML training):

1. **Arrivals & durations — `AzureFunctionsInvocationTrace2021`:**
    - Each trace record provides `(app, func, end_timestamp, duration)` in seconds.
    - Reconstruct the exact open-loop arrival timestamp:
      $$t_{\text{arr}} = \text{end\_timestamp} - \text{duration}$$
    - Clamp any negative or malformed rows ($t_{\text{arr}} < 0$ or $\text{duration} \le 0$); drop corrupt entries and report the dropped-row count.
    - Shift all timestamps by $t_0 = \min(t_{\text{arr}})$ so each scenario begins at virtual time $0$, and sort stably by $(t_{\text{arr}}, \text{orig\_index})$.
    - Preserve original function identities mapped deterministically to integer `fnID`s (`0..|F|-1`).
    - _Duration bias caveat:_ `AzureFunctionsInvocationTrace2021` does not label whether an individual recorded `duration` included a cold start. Replay treats recorded `duration` as $t_{\text{exec}}(r)$ and applies the simulator's calibrated $t_{\text{cold}}(f)$ uniformly across all 9 policies so relative comparisons remain unbiased.

2. **Heterogeneous memory footprints — `AzureFunctionsDataset2019`:**
    - Use the per-application allocated memory distribution (`AverageAllocatedMb` in `app_memory_percentiles.anon.d*.csv`) from the 2019 dataset to form empirical cumulative weights.
    - Clamp sampled values to `[128, 2048]` MB and snap each to the nearest tier in:
      $$m_f \in \{128,\; 256,\; 512,\; 1024,\; 2048\}\text{ MB}$$
      (breaking exact midpoints upward to the conservative larger tier).
    - Assign each `fnID` a single fixed tier deterministically using a dedicated seeded RNG (`memSeed`) derived from the run config, so **all 9 policies observe identical per-function memory footprints**.

3. **Cold-start boot latency model:**
    - Calibrate per-tier cold-start initialization time $t_{\text{cold}}(f)$ as a monotonic function of sandbox size (configurable in `pkg/sim`; calibrated against measured container startup times on the Docker testbed in Phase 4/5). Default simulator baseline: linear-with-floor scaling spanning `150 ms` (`128 MB`) to `1200 ms` (`2048 MB`), validated against real cgroup startup measurements.

### 3.3 Controlled Stress Regimes & Sweep Axes

To expose the failure modes masked by unstressed benchmarks (`5 × 16 GB` VMs, 40 functions, `≤ 78 RPS`), evaluation sweeps across four axes:

| Sweep Axis                | Settings                                              | Purpose                                                                                                                                                                                                                                                                                        |
| ------------------------- | ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Burst multiplier**      | `1×` (replay), `5×`, `10×`, `20×` flash-crowd windows | Inside each selected burst window $[t_s, t_e]$ (e.g., `30–120s`), scale inter-arrival gaps by $1/\beta$ ($\beta \in \{5, 10, 20\}$): $t'_i = t_s + (t_i - t_s)/\beta$ (or overlay $\beta - 1$ deterministically jittered trace copies) while keeping timestamps outside $[t_s, t_e]$ unchanged |
| **RAM oversubscription**  | `1.0×` (comfortable), `1.5×`, `2.0×`, `3.0×`          | Set cluster memory budget relative to working-set footprint $M_{\text{ws}}$: $\sum_{w} \text{RAM}_{\max}(w) = M_{\text{ws}} / \rho_{\text{os}}$                                                                                                                                                |
| **Cluster scale**         | `10`, `50`, `100`, `250`, `500` workers               | Expose $O(                                                                                                                                                                                                                                                                                     | W   | )$ cold-scan scaling costs and lock contention vs. Power-of-$k$ |
| **Reproducibility seeds** | `≥ 5` distinct seeds per sweep point                  | Report mean/median and dispersion (std or IQR) across identical arrival/memory seeds per policy                                                                                                                                                                                                |

**Working-set definition ($M\_{\text{ws}}$):** Sum of $m_f$ over all distinct functions active within the evaluated trace window, ensuring oversubscription ratios (`1.5×–3×`) are comparable across traces and cluster sizes.

**Warmup & sample-size rules:**

- Exclude the initial cold-cluster warmup interval (`warmup = 60s` default) from steady-state latency and cold-start metrics, while reporting full-run totals (`OOMCount`, `AdmissionRejectCount`) separately.
- Size evaluation traces so each measured run completes **`≥ 10,000`** invocations whenever reporting **`p99.9`** latency (minimum `1,000` for `p99`).

### 3.4 Data Hygiene

- Raw trace archives (`*.csv`, `*.tar.gz`, `*.zip`) must remain **untracked** and outside git history.
- Unit/CI tests use compact deterministic synthetic traces generated in Go (seeded) or tiny fixture snippets.

### 3.5 Playbook Preset Calibration & Sensitivity Ablation

Because FaaST-Q's 4 `Playbook` presets (`DefaultPlaybooks` in `pkg/scheduler/playbook.go`) combine literature-grounded mechanisms (Power-of-$k$ from Mitzenmacher TPDS '01, low-load packing + core-proportional spillover from Hermod SoCC '22, and dynamic keep-alive scaling from Shahrad et al. ATC '20 / FaasCache ASPLOS '21) with heuristic initial constants, their exact values are empirically backed via a **disjoint calibration-vs-evaluation protocol**:

1. **Disjoint Trace Split (No Overfitting):**
   - **Calibration window:** Held-out early slice of `AzureFunctionsInvocationTrace2021` (e.g., Days 1–2) paired with `AzureFunctionsDataset2019` memory tiers.
   - **Evaluation window:** Strictly disjoint later slice (e.g., Days 3–7) plus synthetic flash-crowd bursts (`5×–20×`) and oversubscription sweeps (`1.5×–3.0×`), used for all reported 9-policy comparisons.
2. **Regime-Specific Parameter Sweep (via `PlaybookStore.SwapCustom`):**
   - Across the 4 target operating regimes (`Low RAM Steady`, `Moderate Mixed`, `2.0× RAM Oversubscription`, `10× Flash Burst`), sweep:
     - `TTLScale` $\in \{0.3, 0.4, 0.6, 0.8, 1.0, 1.5, 2.0\}$
     - `CPUWeight : RAMWeight` $\in \{10:1, 4:1, 5:5, 3:10, 1:10\}$
     - `ColdK` $\in \{2, 4, 8\}$
     - `SpilloverLoadThresh` $\in \{1\times C_w, 2\times C_w, 3\times C_w\}$
   - Validate (or refine) each preset against the empirical Pareto frontier of `p99Slowdown`, `ColdStartRate`, and `AdmissionRejectRate` in its target regime, and report the calibration table in the final evaluation.
3. **Sensitivity / Robustness Ablation (`±25%` Perturbation):**
   - Perturb numeric Playbook constants (`TTLScale`, weight ratios, `SpilloverLoadThresh`) by `±25%` on the disjoint evaluation window and verify that FaaST-Q's Coach maintains stable composite reward and `0` OOMs—demonstrating that gains come from the two-speed Player–Coach architecture rather than fragile hand-tuning.

---

## 4. Required Metric Formulas

Every benchmark run emits the full metric set below in a unified JSON summary schema shared by `pkg/sim` and the live open-loop load generator.

### 4.1 Latency & Slowdown (Completed Invocations $R_{\text{ok}}$)

For each completed request $r \in R_{\text{ok}}$, let:

- $t_{\text{arr}}(r)$ = scheduled open-loop arrival time (includes queueing delay!)
- $t_{\text{done}}(r)$ = completion time
- $t_{\text{exec}}(r) > 0$ = pure warm execution duration

- **End-to-end latency:**
  $$L(r) = t_{\text{done}}(r) - t_{\text{arr}}(r)$$
  Report **`p50`**, **`p99`**, and **`p99.9`** of $\{L(r) : r \in R_{\text{ok}}\}$.
- **Per-request slowdown:**
  $$S(r) = \frac{L(r)}{t_{\text{exec}}(r)} \ge 1$$
  Report **`p99Slowdown`** = 99th percentile of $\{S(r) : r \in R_{\text{ok}}\}$ (used in the Coach reward with fixed cap $S_{\max} = 10.0$).

### 4.2 Cold Starts, Memory Safety & Evictions

Let $R_{\text{total}}$ be total scheduled arrivals, $R_{\text{dispatched}}$ requests sent to a worker, and $R_{\text{cold}}$ dispatched requests that initialized a new sandbox:

- **Cold-start rate (%):**
  $$\text{ColdStartRate} = 100 \cdot \frac{|R_{\text{cold}}|}{|R_{\text{dispatched}}|}$$
  _(Normalized to fraction $[0, 1]$ inside the Coach reward equation. Always report alongside `AdmissionRejectRate` and `OOMRate` because dropping hard requests shrinks $|R\_{\text{dispatched}}|$.)_
- **OOM count & rate:**
  $$\text{OOMCount} = \text{total worker OOM failures}, \qquad \text{OOMRate} = \frac{\text{OOMCount}}{|R_{\text{total}}|}$$
- **Admission-rejection rate:**
  $$\text{AdmissionRejectRate} = \frac{\text{AdmissionRejectCount}}{|R_{\text{total}}|}$$
- **Combined safety penalty rate** (used in Coach reward):
  $$\text{guardrailOrOOMRate} = \frac{\text{OOMCount} + \text{AdmissionRejectCount}}{|R_{\text{total}}|}$$
- **Forced-eviction rate:**
  $$\text{ForcedEvictionRate} = \frac{\text{ForcedEvictionCount}}{|R_{\text{cold}}|}$$
  (Forced evictions per cold start; also report raw `ForcedEvictionCount` and TTL expirations separately.)

### 4.3 Memory Efficiency (`WMT` & `EMCR`)

Integrated over the run horizon $[0, T]$ across all workers $w \in W$:

- **Wasted Memory Time (`WMT`, MB·s):**
  $$\text{WMT} = \sum_{w \in W} \sum_{s \in \text{sandboxes}(w)} m_{f(s)} \cdot T_{\text{idle}}(s)$$
  where $T_{\text{idle}}(s)$ is the total time sandbox $s$ spent resident in RAM while `idle` (not executing a request).
- **Effective Memory Conservation Ratio (`EMCR`):**
  $$\text{EMCR} = \frac{\sum_{s} m_{f(s)} \cdot T_{\text{busy}}(s)}{\sum_{s} m_{f(s)} \cdot \bigl(T_{\text{busy}}(s) + T_{\text{idle}}(s)\bigr)}$$
  Range $[0, 1]$; higher means a greater share of allocated sandbox memory-time performed useful execution rather than sitting idle.

### 4.4 Load Balance (Coefficient of Variation)

For a vector of per-worker values $x = (x_1, \dots, x_{|W|})$ with mean $\mu = \frac{1}{|W|}\sum_w x_w$ and population standard deviation $\sigma = \sqrt{\frac{1}{|W|}\sum_w (x_w - \mu)^2}$:

$$\text{CV}(x) = \begin{cases} \sigma / \mu & \text{if } \mu > 0 \\ 0 & \text{otherwise} \end{cases}$$

- **RAM-utilization CV:** $\text{CV}\bigl(\bar{u}_1, \dots, \bar{u}_{|W|}\bigr)$, where $\bar{u}_w$ is worker $w$'s time-averaged memory utilization $\frac{1}{T}\int_0^T \frac{\text{UsedRAM}_w(t)}{\text{RAM}_{\max}(w)}\,dt$.
- **Request-count CV:** $\text{CV}\bigl(N_1, \dots, N_{|W|}\bigr)$, where $N_w$ is total requests assigned to worker $w$ over the run. _(Also compatible with Hiku's per-second variant when sampling at `1s` buckets.)_

### 4.5 Control-Plane Overhead

Measured via Go `testing.B` microbenchmarks and live scheduler instrumentation:

- **Scheduler decision latency:** `p50`, `p99`, `p99.9` wall time of `OnArrival(req)` (target: `1–5 µs` hot path).
- **Hot-path allocations:** `B/op` and `allocs/op` from `go test -bench=. -benchmem ./pkg/scheduler/...` (required: **`0 B/op`, `0 allocs/op`**).
- **Throughput per Go core:** sustained `OnArrival` decisions/sec divided by `GOMAXPROCS` across `1..N` CPU cores.

### 4.6 Coach Composite Reward (Reference)

Matches [README.md](../README.md) and [PROBLEM_STATEMENT.md](PROBLEM_STATEMENT.md) exactly, bounded in $[-1, 0]$:

$$r_t = -\Bigl(0.5 \cdot \min\!\bigl(1,\; \tfrac{\text{p99Slowdown} - 1}{S_{\max}}\bigr) + 0.3 \cdot \text{coldStartRate} + 0.2 \cdot \text{guardrailOrOOMRate}\Bigr)$$

where `coldStartRate` and `guardrailOrOOMRate` are computed over the Coach decision window as fractions in $[0, 1]$, `p99Slowdown` is clamped below at `1.0`, and $S_{\max} = 10.0$. _(All metrics in Sections 4.1–4.4 are reported at run level after warmup trimming; the Coach evaluates the same formulas per `60s` / tripwire window, skipping RL updates when window samples `< 30`.)_
