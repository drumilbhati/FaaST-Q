package scheduler

// Scheduler is the unified control-plane interface implemented by all 9
// evaluated scheduling policies (5 static baselines and 4 FaaST-Q variants) and
// driven identically by the discrete-event simulator (pkg/sim) and the live
// control plane (cmd/scheduler).
//
// # Concurrency & Locking Contract
//
//   - Thread safety: All four methods MUST be safe for concurrent invocation
//     from multiple goroutines (e.g., concurrent HTTP/RPC arrival handlers
//     running alongside async worker OFFER/EVICT/STATUS receivers).
//   - Minimal critical sections: Implementations that shard internal state
//     (such as FaaST-Q's shards[fnID % K]) MUST keep shard sync.Mutex holds
//     strictly limited to in-memory queue operations and integer scoreboard
//     updates.
//   - No blocking I/O under locks: Implementations MUST NEVER perform network
//     I/O, Docker/containerd calls, logging, synchronous telemetry scraping, or
//     RL updates while holding a hot-path lock.
//   - Lock ordering: If an implementation must ever acquire multiple shard
//     locks simultaneously, it MUST acquire them in strictly ascending shard
//     index order to prevent deadlocks.
//   - Hot-path invariants (FaaST-Q): OnArrival MUST remain allocation-free
//     (0 B/op, 0 allocs/op), avoid floating-point math in worker scoring, avoid
//     global O(|W|) cluster scans, and enforce the non-overridable worker RAM
//     admission guardrail (FreeRAMMB >= MemReqMB).
type Scheduler interface {
	// OnArrival routes an incoming invocation synchronously on the dispatch hot
	// path and returns a Decision indicating either the chosen worker or an
	// admission rejection.
	//
	// Implementations with predicted scoreboards should update predicted worker
	// load (and reserve estimated cold-start RAM) atomically/under lock before
	// returning so concurrent burst arrivals do not herd onto booting workers.
	OnArrival(req Request) Decision

	// OnWorkerOffer registers an idle warm sandbox advertised proactively by a
	// worker after finishing execution or during reconnect resync.
	//
	// Safe to invoke concurrently with OnArrival, OnWorkerEvict, and
	// OnWorkerStatus.
	OnWorkerOffer(ev OfferEvent)

	// OnWorkerEvict notifies the scheduler that a worker has removed an idle
	// warm sandbox (via TTL expiration or forced memory eviction) so stale warm
	// offers are invalidated or removed.
	//
	// Safe to invoke concurrently with OnArrival, OnWorkerOffer, and
	// OnWorkerStatus.
	OnWorkerEvict(ev EvictEvent)

	// OnWorkerStatus reconciles the scheduler's in-memory predicted worker load
	// and free RAM against periodic asynchronous worker heartbeats.
	//
	// Safe to invoke concurrently with OnArrival, OnWorkerOffer, and
	// OnWorkerEvict.
	OnWorkerStatus(st WorkerStatus)
}
