// Package scheduler defines the unified FaaST-Q scheduling contract, core
// pointer-free hot-path value types, and scheduling policy implementations
// shared identically by the discrete-event simulator (pkg/sim) and the live
// control plane (cmd/scheduler).
package scheduler

import "time"

// RejectReason identifies why a scheduler rejected an incoming invocation.
// Stored as a uint8 enum rather than a string so Decision remains pointer-free
// (noscan) and allocation-free on the hot path.
type RejectReason uint8

const (
	// RejectNone indicates the request was accepted and assigned to a worker.
	RejectNone RejectReason = iota
	// RejectInsufficientRAM indicates no candidate worker satisfied FreeRAMMB >= MemReqMB.
	RejectInsufficientRAM
	// RejectOverloaded indicates all candidate workers exceeded the active load threshold.
	RejectOverloaded
	// RejectNoWorkers indicates the scheduler has no registered healthy workers.
	RejectNoWorkers
	// RejectInvalidRequest indicates the request failed basic input validation.
	RejectInvalidRequest
)

// String returns a human-readable label for logging and metrics reporting.
// Not intended for hot-path dispatch comparisons.
func (r RejectReason) String() string {
	switch r {
	case RejectNone:
		return "none"
	case RejectInsufficientRAM:
		return "insufficient_ram"
	case RejectOverloaded:
		return "overloaded"
	case RejectNoWorkers:
		return "no_workers"
	case RejectInvalidRequest:
		return "invalid_request"
	default:
		return "unknown"
	}
}

// Request represents one incoming function invocation passed to Scheduler.OnArrival.
//
// All fields are fixed-size scalar values (pointer-free / noscan) ordered to
// minimize struct padding. ArrivalNs uses integer nanoseconds rather than
// time.Time because time.Time embeds a *time.Location pointer.
type Request struct {
	ArrivalNs    int64         // Open-loop arrival timestamp in nanoseconds (virtual or monotonic).
	ExecDuration time.Duration // Calibrated warm execution duration (simulator); 0 on live path.
	FnID         uint32        // Unique function identifier.
	MemReqMB     uint32        // Required sandbox memory footprint in MB.
}

// Decision is the routing result returned synchronously by Scheduler.OnArrival.
//
// Pointer-free (noscan). Carrying TTLScale directly in Decision lets the slow
// RL Coach scale per-function worker keep-alive histograms cluster-wide without
// adding an extra control plane channel.
type Decision struct {
	WorkerID uint32       // Target worker ID; valid only when !Rejected.
	TTLScale float32      // Keep-alive TTL multiplier (e.g. 0.4..1.5); 0 means default 1.0.
	Reason   RejectReason // RejectNone when accepted; non-zero rejection code when Rejected.
	IsWarm   bool         // True if routed to a worker with an advertised idle warm sandbox.
	Rejected bool         // True if no worker satisfied admission guardrails.
}

// OfferEvent signals that a worker holds an idle warm sandbox ready for FnID.
//
// Pointer-free (noscan). WorkerEpoch enables lazy invalidation of stale warm
// offers without stop-the-world heap scans, and TimestampNs enables FIFO
// tie-breaking for baselines such as Vanilla Hiku.
type OfferEvent struct {
	WorkerEpoch uint64 // Worker's monotonic state epoch when the offer was created.
	TimestampNs int64  // Event timestamp in nanoseconds (virtual or monotonic).
	WorkerID    uint32 // Offering worker ID.
	FnID        uint32 // Function ID of the warm idle sandbox.
}

// EvictEvent signals that a worker removed an idle warm sandbox for FnID due to
// TTL expiration or memory-pressure forced eviction.
//
// Pointer-free (noscan). MemMB lets the scheduler optimistically credit freed
// RAM on its predicted scoreboard immediately without waiting for the next
// periodic STATUS heartbeat.
type EvictEvent struct {
	WorkerEpoch uint64 // Worker's monotonic state epoch (not bumped on single-fn evictions).
	EvictSeq    uint64 // Per-worker monotonic eviction sequence for causal ordering with WorkerStatus (0 = unsequenced).
	WorkerID    uint32 // Worker ID where the sandbox was evicted.
	FnID        uint32 // Function ID of the evicted sandbox.
	MemMB       uint32 // Reclaimed sandbox memory footprint in MB.
	Forced      bool   // True for memory-pressure forced eviction; false for TTL expiration.
}

// WorkerStatus carries an asynchronous worker telemetry report used to
// reconcile the scheduler's predicted load/RAM scoreboard and detect worker
// heartbeat lease timeouts.
//
// Pointer-free (noscan).
type WorkerStatus struct {
	TotalRAMMB  uint64 // Fixed worker memory ceiling in MB.
	FreeRAMMB   uint64 // Observed available worker memory in MB.
	TimestampNs int64  // Heartbeat timestamp in nanoseconds (virtual or monotonic).
	EvictSeq    uint64 // Highest EvictSeq already reflected in FreeRAMMB (0 = unsequenced).
	WorkerID    uint32 // Reporting worker ID.
	Load        uint32 // Observed active in-flight request count on the worker.
}
