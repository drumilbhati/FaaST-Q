# FaaST-Q Data Structures — A Simple, Plain-English Guide

This guide explains **every data structure** in **FaaST-Q** (`faastq`) in **build order**: starting with the simplest pieces that depend on nothing, then moving up to the bigger pieces built from them.

No heavy jargon required. To make everything click, picture FaaST-Q as a **busy restaurant kitchen**:

| Kitchen Analogy | FaaST-Q Concept |
| --- | --- |
| A **dish** on the menu (e.g., *Pasta*, *Soup*) | A serverless **function** (`fnID`) |
| A **cooking station** with fixed counter space and burners | A **worker** node (`workerID`) with fixed RAM and vCPUs |
| A **hot pan already on the stove** for a dish | A **warm** container/sandbox ready to reuse |
| **Washing, pulling out, and heating a cold pan** | A **cold start** (slow, takes extra memory and time) |
| **Counter space** on a station | **RAM / memory** (`FreeRAMMB`, `TotalRAMMB`) |
| The **fast order host** assigning each ticket in a split second | The **Player** (`FaaSTQScheduler`) |
| The **kitchen manager** reviewing the last minute and picking a game plan | The **Coach** (`Coach`) |
| A **pre-printed game-plan card** (*Balanced*, *Rush Hour*, etc.) | A **`Playbook`** |
| A **fast-forward rehearsal** of a whole day of orders | The **simulator** (`pkg/sim`) |

---

## Layer 0 — The Basic Building Blocks (No Dependencies)

These are simple "index cards" holding raw facts. They do not contain any of our other data structures.

### 1. `Request` — An Incoming Order Ticket
- **What it is:** The details of one incoming customer request that needs to be sent to a station right now.
- **Why we need it:** The fast host needs to know *which* dish was ordered, *how much* counter space it needs, and *when* it arrived.
- **Example:**
  > *"Order arrived at `1.2 ms`: please cook **Dish #7 (Pasta)**, needs **512 MB** of counter space."*

### 2. `Decision` — The Host's Answer Slip
- **What it is:** The host's immediate answer after receiving a `Request`. It says which station should take the order, whether a hot pan is already waiting, whether the order had to be turned away because every station is full, and how long stations should keep their pans hot.
- **Why we need it:** Putting the "keep-hot multiplier" (`TTLScale`) right on the answer slip lets the manager gently tighten or loosen pan-warmth across the whole kitchen without sending extra memos.
- **Example:**
  > *"Send to **Station #3**. **Hot pan ready!** **Not rejected.** Keep pans warm for **1.0×** the usual time."*

### 3. `OfferEvent` — A "My Pan Is Ready!" Call
- **What it is:** A quick shout from a station saying it just finished a dish and now has a clean, hot pan ready for the next order of that same dish.
- **Why we need it:** This is the "pull" in *pull-based scheduling*. Instead of the host guessing who is ready, stations volunteer when they are ready.
- **Example:**
  > *"**Station #3** says: I have a hot pan for **Dish #7 (Pasta)**! (Station version tag: **#12**.)"*

### 4. `EvictEvent` — A "I Put That Pan Away" Call
- **What it is:** A note from a station saying it cooled down and cleared away a dish's pan (either because nobody ordered it for a while, or to free up counter space for another dish), including how much counter space (`MemMB`) it just freed.
- **Why we need it:** Stops the host from sending a customer to a pan that isn't actually there anymore, and lets the host immediately credit the freed counter space on its mental tally without waiting for the next check-in.
- **Example:**
  > *"**Station #3** says: I put away the pan for **Dish #7 (Pasta)** — freed **256 MB**! (Station version tag stays **#12**; only station crashes bump it.)"*

### 5. `WorkerStatus` — A Periodic Check-In Sheet
- **What it is:** An occasional report from a station sharing its *actual* busy count and *actual* free counter space.
- **Why we need it:** The host keeps a fast mental tally to avoid slow phone calls on every order. This check-in fixes any drift so the mental tally stays accurate.
- **Example:**
  > *"**Station #3** check-in: I'm really cooking **2 orders**, and I have **3,072 MB** of free counter space."*

### 6. `Playbook` — A Pre-Printed Game-Plan Card
- **What it is:** A fixed, unchangeable card describing one kitchen strategy: how long to keep pans warm, how much to care about *busyness* vs. *free counter space*, how many stations to peek at for cold orders, and when to stop crowding a busy station.
- **Why we need it:** Instead of the manager wildly tweaking ten knobs at once, they simply pick one of **4 safe, tested cards**:
  - **Warm-First** — Quiet evening with plenty of counter space. Keep pans hot longer (`1.5×` / `90s`), love warm pans.
  - **Balanced** — Everyday default (`1.0×` / `45s`), cares equally about busyness and space.
  - **Memory-Tight** — Counter space is scarce. Cool pans quickly (`0.4×` / `15s`), strongly favor stations with free space.
  - **Burst-Spread** — Sudden lunch rush. Check more stations (`4` instead of `2`) and spread work away from busy chefs quickly.
- **Example (`Memory-Tight`, Card Version #2):**
  > *"Version **#2**: Keep pans warm **0.4×** (**15s** base). Busyness weight: **3**. Free-space weight: **10**. Peek at **2** stations for cold orders. Don't pack on low load. Overflow at **8** active orders."*

### 7. `WorkerState` — One Row on the Host's Whiteboard
- **What it is:** The host's fast, in-memory estimate of one station's current condition: how many orders it's cooking, total counter space, free counter space, and a station version number (`WorkerEpoch`) that ticks upward only when the station crashes, times out, or reconnects (never when a single dish's pan is put away).
- **Why we need it:** Reading a whiteboard in front of you takes nanoseconds; calling the station over the phone takes milliseconds. Because `(Load, FreeRAMMB)` is updated atomically with a single compare-and-swap (CAS), two sudden cold orders on different shards can never double-book the same counter space, while warm reuse adds `+1` order with `0` extra counter space.
- **Example (Row for Station #3):**
  > *"Cooking: **2 orders**. Space: **3,072 MB free** out of **8,192 MB**. Station version tag: **#12**."*

### 8. `WarmOffer` — One Sticky Note in a Dish's Lineup
- **What it is:** A single sticky note representing one available hot pan for a dish. It records *which* station has it, a *ranking score* (lower = better), the station's version tag when the note was posted, and which game-plan card version calculated that score.
- **Why we need it:** Those two tiny version tags plus a per-dish pan counter are clever shortcuts:
  - If a single dish's pan was put away, its per-dish pan counter drops to `0` so that note is **silently tossed** without disturbing *other* dishes' hot pans at the same station; if the whole station crashed, its `WorkerEpoch` bumps and every note from that station is tossed in `O(1)`.
  - If the game-plan card changed, the host **re-scores only a handful of notes at a time** (at most **4** per order) instead of pausing the whole kitchen to re-sort everything.
- **Example:**
  > *"Score: **410** | Station **#3** | Posted at station version **#12** | Scored using game-plan **#2**."*

### 9. `State` — A Quick Weather Report for the Kitchen
- **What it is:** A tiny summary of how the kitchen feels right now, using just two simple labels:
  - **Counter space pressure (3 levels):** Low (`<50%` full), Medium (`50–75%` full), High (`≥75%` full).
  - **Order rush (3 levels):** Steady, Rising (`>+20%` jump), Bursty (`>+50%` spike or `≥20%` cold orders).
- **Why we need it:** `3 × 3 = 9` simple situations total. Keeping it this small means the manager learns quickly and anyone can read the strategy chart in plain sight.
- **Example:**
  > *"Counter space: **High (80% full)**. Traffic: **Bursty (24% cold starts)**. Weather code: **#8**."*

### 10. `Clock` — The Rehearsal Stopwatch
- **What it is:** A fake stopwatch used *only* during simulations (`pkg/sim`).
- **Why we need it:** Real clocks move at real speed and behave slightly differently every run. A fake stopwatch lets us replay an entire day of traffic in seconds — and get the **exact same result** every single time we repeat a test.
- **Example:**
  > *"Fake kitchen time is currently **45.000 seconds** since opening."*

### 11. `TraceEvent` — One Pre-Written Customer Order (for Rehearsals)
- **What it is:** A single line from a real-world order log (Azure cloud traces) saying *when* an order arrives, *which* dish it wants, *how long* it takes to cook, and *how much* counter space it needs.
- **Why we need it:** Lets every scheduling strategy face the exact same rush hour so comparisons are 100% fair.
- **Example:**
  > *"At **0.000s**, order **Dish #7 (Pasta)** (**512 MB**). Takes **120 ms** to cook."*

### 12. `TTLHistogram` — A Dish's Personal "How Often Is It Ordered?" Log
- **What it is:** Kept locally on each station for each dish. It tracks the typical gaps between orders of that dish and suggests a smart keep-hot time (`localTTL`).
- **Why we need it:** Popular dishes (*Coffee*, *Pasta*) should stay hot longer than rare dishes (*Soufflé*). Later, the manager multiplies this local guess by the game plan's `TTLScale`.
- **Example:**
  > *"**Dish #7 (Pasta)** is usually re-ordered within **30 seconds**, so keep its pan hot for **30 seconds**."*

---

## Layer 1 — Organized Containers (Depend on Layer 0)

Now we start putting those simple index cards into neat stacks, rankings, and trays.

### 13. `warmHeap` — A Self-Sorting Stack of Hot-Pan Sticky Notes
- **Built from:** A list of `WarmOffer` sticky notes.
- **What it is:** One tidy stack per dish that always keeps the **best (lowest-score) sticky note right on top**.
- **Why we need it:** When a *Pasta* order arrives, the host doesn't flip through 100 stations — it just grabs the top note instantly.
- **Example (Stack for Dish #7 — Pasta):**
  > **Top:** *Station #3 (score 410)*
  > **Next:** *Station #1 (score 620)*
  > **Bottom:** *Station #5 (score 890)*

### 14. `SlowdownHistogram` — A Delay Tally Board
- **Built from:** Simple atomic counters grouped into fixed buckets (no growing lists).
- **What it is:** Counts how many orders finished near normal speed (`1×`), twice as slow (`2×`), five times as slow (`5×`), or ten times as slow (`10×+`).
- **Why we need it:** Lets the manager spot when the **slowest 1% of orders** (`p99Slowdown`) are suffering — without slowing down the host or using extra memory.
- **Example:**
  > *Last 100 orders: **80** at `1×` speed, **15** at `2×`, **4** at `5×`, **1** at `10×` → worst 1% slowdown is roughly **`5×`**.*

### 15. `QTable` / UCB Table — The Manager's 36-Box Cheat Sheet
- **Built from:** `State` (9 rows) × `Playbook` (4 columns).
- **What it is:** A tiny `9 × 4` scorecard grading how well each game-plan card performed in each kitchen weather condition. Higher (less negative) score = better past results.
- **Why we need it:** Small enough to learn live in minutes (no huge offline training datasets!) and small enough to literally print on one screen and inspect.
- **Example (Row for `High RAM, Bursty`):**
  > *Warm-First: **`-0.80`** | Balanced: **`-0.50`** | Memory-Tight: **`-0.20`** | Burst-Spread: **`-0.10`***
  > → Manager picks **Burst-Spread** (best grade!).

### 16. `eventHeap` — The Rehearsal Master Calendar
- **Built from:** `Clock` timestamps and `TraceEvent` orders.
- **What it is:** The simulator's timeline that always knows what happens *next* (a new order arrives, a chef finishes cooking, a pan cools off and gets put away).
- **Why we need it:** The simulator can jump directly from one important moment to the next instead of wasting time ticking through empty milliseconds.
- **Example (Next 3 calendar entries):**
  > `1.` **10 ms** — New order arrives (*Dish #7*)
  > `2.` **40 ms** — Station #2 finishes cooking *Order #1*
  > `3.` **15,000 ms** — Pan for *Dish #7* cools off at Station #2

### 17. `SandboxPool` — A Station's Actual Stove & Shelf
- **Built from:** `TTLHistogram` + tracked busy/idle pans.
- **What it is:** The live inventory on one real worker station: which pans are actively cooking, which are sitting warm and idle, and how much counter space is used right now.
- **Why we need it:** Keeps real memory strictly inside the station's hard limit (`RAM_max`).
- **Example (Station #3):**
  > *Used space: **1,536 / 8,192 MB***
  > - *Dish #7 (Pasta): **512 MB** — idle & warm*
  > - *Dish #2 (Soup): **1,024 MB** — currently cooking*

### 18. Wire Frames (`pkg/proto`) — Sealed Envelopes Between Host & Stations
- **Built from:** Compact fields matching `Request`, `OfferEvent`, `EvictEvent`, `WorkerStatus`.
- **What it is:** Tiny, tightly packed digital envelopes carrying messages across the network (`DISPATCH`, `RESULT`, `OFFER`, `EVICT`, `STATUS`).
- **Why we need it:** Shorter, cleaner envelopes travel faster and create less garbage cleanup work than bulky text messages.
- **Example:**
  > *Sealed envelope: `[Header | OFFER | Station=3 | Dish=7 | Version=12]`*

---

## Layer 2 — Working Teams & Tools (Depend on Layer 1)

These combine Layer 1 containers into focused sub-systems that do real work.

### 19. `shard` — One Lane of Dish Racks (With Its Own Little Gate)
- **Built from:** A group of `warmHeap` stacks + one tiny lock (`sync.Mutex`).
- **What it is:** Instead of putting all dishes behind **one crowded doorway**, we split dishes into `K` separate lanes (e.g., *Lane 0* handles Dishes 0, 16, 32...; *Lane 1* handles Dishes 1, 17, 33...).
- **Why we need it:** Two helpers grabbing a *Pasta* note and a *Soup* note go down different lanes and **never block each other**.
- **Example:**
  > *Lane #7 (its own small lock): holds the hot-pan stacks for **Dish #7**, **Dish #23**, **Dish #39**...*

### 20. `Telemetry` — The Minute-by-Minute Report Card
- **Built from:** `SlowdownHistogram` + simple running counters (orders arrived, cold starts, rejections, crashes/OOMs).
- **What it is:** A live scoreboard updated quietly in the background without pausing orders.
- **Why we need it:** Gives the manager honest evidence to score the current game-plan card and also powers the fast "alarm bell" (tripwire) if cold starts or memory suddenly spike.
- **Example (End of a 60-second window):**
  > *"Arrived: **1,200** | Cold starts: **180 (15%)** | Rejected: **0** | OOM crashes: **0** | Worst 1% slowdown: **`3.2×`**."*

### 21. `Learner` — The Manager's Brain (3 Swappable Styles)
- **Built from:** `State` + `QTable` / UCB scorecard.
- **What it is:** The decision-maker that looks at the current weather (`State`) and the last grade (`reward`), updates its notes, and chooses which `Playbook` to use next.
- **Why we have 3 versions:** So we can test fairly whether learning really beats simple rules!
  - **`RuleBasedSwitcher`** — Simple hand-written `if/else` checklist (no learning).
  - **`DiscountedUCB`** — "Try-and-remember" bandit that slowly forgets old rush hours.
  - **`QLearner`** — Full reinforcement learner that also remembers how choices today (like keeping pans hot longer) pay off next minute.
- **Example:**
  > *"Weather is **High RAM + Bursty**, last score was **`-0.24`** → update scorecard → pick **Burst-Spread**!"*

### 22. `PriorityEvictor` — The Station's Counter-Space Cleaner
- **Built from:** `SandboxPool` + `TTLHistogram`.
- **What it is:** Decides which *idle* pan to wash and put away first when a station's counter is running out of space.
- **Why we need it:** Smart cleanup saves popular, hard-to-reheat pans and tosses stale, cheap ones instead.
- **Example:**
  > *"Need 1,024 MB now → **put away Dish #9** (rarely ordered, idle 40s, quick to reheat); **keep Dish #7** (popular, used 2s ago)."*

### 23. `workerModel` — A Pretend Cooking Station (for Rehearsals)
- **Built from:** `Clock` + `eventHeap`.
- **What it is:** The simulator's realistic stand-in for a real station: fixed number of burners (orders wait in line if all burners are full), fixed counter space, pan cool-down timers, and crash (OOM) checks when space truly runs out.
- **Why we need it:** Lets us test huge kitchens (up to **500+ stations!**) on one laptop with honest queueing delays and memory limits.
- **Example:**
  > *"Pretend Station #3: **2 of 4 burners busy**, **3,072 MB free**, waiting line: **empty**."*

### 24. `Metrics` — The Final Scorecard Printer
- **Built from:** Recorded finished, rejected, and crashed orders.
- **What it is:** Computes every final comparison number (typical/slowest wait times, cold-start %, crashes/OOMs, wasted idle memory, fairness across stations, host speed) and writes one neat summary report.
- **Why we need it:** Ensures all 9 strategies are judged by the exact same ruler.
- **Example:**
  > *"Worst 1% wait: **420 ms** | Cold starts: **18.2%** | OOM crashes: **0** | Space balance (CV): **0.14**."*

---

## Layer 3 — The Complete Systems (Depend on Layers 0–2)

Put everything together and you get the full running system.

### 25. `FaaSTQScheduler` — The Fast Host ("The Player")
- **Built from:** `shard` lanes, `WorkerState` whiteboard, active `Playbook` pointer, `Telemetry`, and all Layer 0 cards.
- **What it does:** Handles every incoming order in roughly **1–5 microseconds** without pausing or wasting memory:
  1. Peek at the current `Playbook` card.
  2. Enter the dish's `shard` lane and grab the best `WarmOffer` sticky note from its `warmHeap`.
  3. Throw away stale notes, enforce the **unbreakable free-space rule** (`FreeRAM >= memReqMB`), and lazily re-score up to **4** outdated notes if the card just changed.
  4. If no hot pan qualifies, quickly peek at a small random sample of stations (**Power-of-`k`**, e.g. 2 or 4) that have enough free space.
  5. Update the whiteboard immediately and hand back the `Decision`.
- **Example:**
  > *Order arrives (`Dish #7`, `512 MB`) → grabs **Station #3** (hot pan, space OK) → updates whiteboard → done in **`~2 µs`**.*

### 26. The 5 Static Baseline Schedulers — The Competitors
- **Built from:** The same `Request` / `Decision` / `Scheduler` interface so they plug into the exact same tests.
- **What they are:** Five classic rival hosts we compare against:
  - **CH-BL** — Fixed hash-ring assignment with a crowding limit (`c = 1.25`).
  - **Least-Loaded** — Always scans every station to find the least busy chef (no warm-pan memory).
  - **Greedy Packing** — Always stuffs the order onto the fullest station that still fits.
  - **Hermod-style Hybrid** — Prefers a dish's usual warm stations until they get busy (`8` orders), then falls back to least-busy.
  - **Vanilla Hiku** — Pull-based queues ranked *only* by active count (ignores memory sizes) with a full-kitchen scan on cold misses.

### 27. `Coach` — The Kitchen Manager (Background Loop)
- **Built from:** `Telemetry`, `State`, `Learner`, and the pointer to swap `Playbook` cards.
- **What it does:** Runs quietly on its own separate track every **60 seconds** — with a **5-second safety glance** that wakes up early if cold starts or memory jump by **more than 25%**. It reads the report card (skipping learning if fewer than `30` orders arrived so tiny noisy samples don't mislead it), updates its `Learner`, and silently flips the host's active `Playbook` card to the winner.
- **Safety guarantee:** The manager can *only* swap between the 4 safe game-plan cards. It can **never** disable the free-space safety check.
- **Example:**
  > *60s timer rings → reads report card → weather is `High RAM + Bursty` → grades previous card → flips host's active card to **`Burst-Spread`** in one instant swap.*

### 28. `worker.Daemon` (`faastq-worker`) — A Real Kitchen Station
- **Built from:** `SandboxPool`, `PriorityEvictor`, and `pkg/proto` envelopes.
- **What it does:** Runs on each actual machine, enforces real Linux memory limits (cgroups), runs containers for dishes, calculates `localTTL(dish) × TTLScale`, cleans up space under pressure, and sends `OFFER`, `EVICT`, and `STATUS` envelopes back to the scheduler.
- **Example:**
  > *Finishes **Dish #7** → sends `OFFER` → later, memory tightens → `PriorityEvictor` puts away **Dish #9** → sends `EVICT`.*

### 29. `sim.Engine` (`faastq-sim`) — The Full Kitchen Rehearsal Simulator
- **Built from:** `Clock`, `eventHeap`, `workerModel`, `Metrics`, and *any* of the 9 schedulers.
- **What it does:** Reads real Azure order logs, spins up a pretend kitchen of `10` to `500+` stations, plays every order on exact open-loop schedule (never pausing the line when chefs fall behind), and outputs a fair, repeatable `Metrics` report.
- **Example:**
  > *`sim.Engine(seed=42, policy=FaaST-Q, trace=Azure2021, workers=100)` → runs full replay in seconds → saves `metrics.json`.*

---

## The Big Picture in One Flow

```text
Layer 0  Simple index cards        (Request, Decision, Playbook, WorkerState, WarmOffer, State, ...)
   ↓
Layer 1  Organized stacks & grids  (warmHeap, SlowdownHistogram, QTable, eventHeap, SandboxPool, proto)
   ↓
Layer 2  Focused helpers & lanes   (shard, Telemetry, Learner, PriorityEvictor, workerModel, Metrics)
   ↓
Layer 3  Full working machines     (FaaSTQScheduler, 5 Baselines, Coach, worker.Daemon, sim.Engine)
```

---

## Further Reading
- [README.md](../../README.md) — Overall architecture and the 4 `Playbook` presets
- [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md) — Why each choice was made (`DD-01`–`DD-10`) plus visual diagrams
- [EVALUATION_METHODOLOGY.md](../EVALUATION_METHODOLOGY.md) — Exact baseline rules, Azure trace calibration, and metric formulas
