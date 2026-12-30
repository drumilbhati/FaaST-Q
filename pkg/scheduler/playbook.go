package scheduler

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// PlaybookID identifies one of FaaST-Q's 4 pre-validated immutable scheduling
// playbooks selected by the slow-loop RL Coach.
type PlaybookID uint8

const (
	// PlaybookWarmFirst maximizes warm reuse under steady traffic with ample RAM.
	PlaybookWarmFirst PlaybookID = iota
	// PlaybookBalanced is the default balanced CPU/RAM scheduling playbook.
	PlaybookBalanced
	// PlaybookMemoryTight aggressively conserves RAM under high memory pressure.
	PlaybookMemoryTight
	// PlaybookBurstSpread widens cold-start spreading and CPU weighting under bursts.
	PlaybookBurstSpread

	// NumPlaybooks is the fixed action-space cardinality (4) shared with pkg/coach.
	NumPlaybooks = 4
)

// Valid reports whether id refers to one of the 4 defined playbooks.
func (id PlaybookID) Valid() bool {
	return id < NumPlaybooks
}

// String returns a concise canonical label for logging and metrics output.
// Not intended for hot-path dispatch comparisons.
func (id PlaybookID) String() string {
	switch id {
	case PlaybookWarmFirst:
		return "warm-first"
	case PlaybookBalanced:
		return "balanced"
	case PlaybookMemoryTight:
		return "memory-tight"
	case PlaybookBurstSpread:
		return "burst-spread"
	default:
		return "unknown"
	}
}

// Playbook is an immutable scheduling parameter preset published atomically
// from the slow-loop Coach to the fast-path Player via atomic.Pointer[Playbook].
//
// Pointer-free (noscan). TTL contract: Decision.TTLScale is the sole wire
// multiplier applied to each worker's local adaptive IAT / base TTL; BaseTTL
// is informational / worker fallback documentation only.
type Playbook struct {
	BaseTTL             time.Duration // Informational / worker fallback keep-alive TTL.
	Epoch               uint64        // Monotonic publication generation (>= 1 for active playbooks).
	TTLScale            float32       // Cluster-wide keep-alive TTL multiplier (0.4..1.5).
	CPUWeight           uint32        // Fixed-point weight for normalized Load (0..1000).
	RAMWeight           uint32        // Fixed-point weight for normalized usedRAMRatio (0..1000).
	ColdK               uint32        // Power-of-k cold-start candidate sample size.
	SpilloverLoadThresh uint32        // Warm spillover active-load cutoff.
	ID                  PlaybookID    // Canonical preset identifier.
	PackAtLowLoad       bool          // Prefer tight bin-packing on low-load cold placement.
}

// DefaultPlaybooks defines FaaST-Q's 4 pre-validated playbook presets aligned
// with README.md and docs/design/DESIGN_DECISIONS.md.
//
// Each preset starts at Epoch = 1 so active playbooks are cleanly distinct from
// zero-initialized WarmOffer{PlaybookEpoch: 0} entries.
var DefaultPlaybooks = [NumPlaybooks]Playbook{
	PlaybookWarmFirst: {
		ID:                  PlaybookWarmFirst,
		Epoch:               1,
		TTLScale:            1.5,
		BaseTTL:             90 * time.Second,
		CPUWeight:           4,
		RAMWeight:           1,
		ColdK:               2,
		PackAtLowLoad:       true,
		SpilloverLoadThresh: 12,
	},
	PlaybookBalanced: {
		ID:                  PlaybookBalanced,
		Epoch:               1,
		TTLScale:            1.0,
		BaseTTL:             45 * time.Second,
		CPUWeight:           5,
		RAMWeight:           5,
		ColdK:               2,
		PackAtLowLoad:       true,
		SpilloverLoadThresh: 8,
	},
	PlaybookMemoryTight: {
		ID:                  PlaybookMemoryTight,
		Epoch:               1,
		TTLScale:            0.4,
		BaseTTL:             15 * time.Second,
		CPUWeight:           3,
		RAMWeight:           10,
		ColdK:               2,
		PackAtLowLoad:       false,
		SpilloverLoadThresh: 8,
	},
	PlaybookBurstSpread: {
		ID:                  PlaybookBurstSpread,
		Epoch:               1,
		TTLScale:            0.8,
		BaseTTL:             30 * time.Second,
		CPUWeight:           10,
		RAMWeight:           4,
		ColdK:               4,
		PackAtLowLoad:       false,
		SpilloverLoadThresh: 4,
	},
}

// DefaultPlaybook returns an immutable value copy of the preset for id.
// Returns (Playbook{}, false) if id is out of range.
func DefaultPlaybook(id PlaybookID) (Playbook, bool) {
	if !id.Valid() {
		return Playbook{}, false
	}
	return DefaultPlaybooks[id], true
}

// WorkerState is a pointer-free (noscan) value snapshot of one worker's
// predicted load, memory capacity, and worker-wide invalidation epoch.
//
// Epoch invariant: Epoch is strictly a worker-wide invalidation generation
// bumped ONLY on worker failure/heartbeat timeout or reconnect resync—never on
// single-function evictions (which use per-(fnID, workerID) idle counts inside
// each shard so evicting function g never falsely invalidates warm offers for
// function f on the same worker).
type WorkerState struct {
	TotalRAMMB uint64 // Fixed worker memory ceiling in MB (0 indicates unhealthy/dead worker).
	FreeRAMMB  uint64 // Predicted available worker memory in MB.
	Epoch      uint64 // Worker-wide invalidation generation (crash/timeout/resync only).
	Load       uint32 // Predicted active in-flight request count.
}

// WarmOffer is a pointer-free (noscan) entry stored in per-function binary
// min-heaps ([]WarmOffer) for zero-allocation hot-path dispatch.
type WarmOffer struct {
	WorkerEpoch   uint64 // WorkerState.Epoch captured when this offer was enqueued.
	PlaybookEpoch uint64 // Playbook.Epoch used when Score was computed.
	Score         uint32 // Pure-integer fixed-point score from ScoreWorker (lower is better).
	WorkerID      uint32 // Offering worker ID.
}

const scoreScale uint64 = 1000

// ScoreWorker computes a pure-integer fixed-point composite worker score where
// lower values are strictly preferred.
//
// Both Load and usedRAMRatio are normalized onto the same 0..1000 integer scale
// before weighting so CPUWeight and RAMWeight have commensurate authority across
// all 4 playbooks:
//
//	loadNorm     = min(1000, Load * 1000 / max(1, pb.SpilloverLoadThresh))
//	usedRAMRatio = (TotalRAMMB - FreeRAMMB) * 1000 / TotalRAMMB
//	score        = pb.CPUWeight*loadNorm + pb.RAMWeight*usedRAMRatio
//
// Uses zero floating-point operations, zero reflection, and zero heap
// allocations. Safely handles pb == nil, TotalRAMMB == 0, FreeRAMMB > TotalRAMMB,
// SpilloverLoadThresh == 0, and extreme uint64/uint32 inputs without division by
// zero, underflow, or wraparound.
func ScoreWorker(w WorkerState, pb *Playbook) uint32 {
	if pb == nil {
		return math.MaxUint32
	}

	thresh := uint64(pb.SpilloverLoadThresh)
	if thresh == 0 {
		thresh = 1
	}
	loadNorm := (uint64(w.Load) * scoreScale) / thresh
	if loadNorm > scoreScale {
		loadNorm = scoreScale
	}

	usedRAMRatio := usedRAMRatioFixed(w.TotalRAMMB, w.FreeRAMMB)

	// Both terms are <= MaxUint32 * 1000 (~4.29e12), so their sum never overflows uint64.
	score := uint64(pb.CPUWeight)*loadNorm + uint64(pb.RAMWeight)*usedRAMRatio
	if score > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(score)
}

// usedRAMRatioFixed computes used RAM utilization on an integer 0..1000 scale
// with zero floating-point operations, zero underflow, and zero overflow.
func usedRAMRatioFixed(totalRAMMB, freeRAMMB uint64) uint64 {
	if totalRAMMB == 0 {
		// Unhealthy or uninitialized worker has no usable RAM headroom.
		return scoreScale
	}
	if freeRAMMB >= totalRAMMB {
		return 0
	}
	usedRAMMB := totalRAMMB - freeRAMMB
	if usedRAMMB <= math.MaxUint64/scoreScale {
		return (usedRAMMB * scoreScale) / totalRAMMB
	}
	// Overflow-safe integer scaling for extreme uint64 values.
	scaledTotal := totalRAMMB / scoreScale
	if scaledTotal == 0 {
		return scoreScale
	}
	ratio := usedRAMMB / scaledTotal
	if ratio > scoreScale {
		return scoreScale
	}
	return ratio
}

// scoreWorker is the package-internal alias matching FaaST-Q design docs and
// Player hot-path call sites.
func scoreWorker(w WorkerState, pb *Playbook) uint32 {
	return ScoreWorker(w, pb)
}

// PlaybookStore holds the active immutable *Playbook for lock-free hot-path
// reads via atomic.Pointer[Playbook] while guaranteeing strictly monotonic
// Epoch progression on slow-path swaps from the Coach.
type PlaybookStore struct {
	current atomic.Pointer[Playbook]
	writeMu sync.Mutex
	epoch   uint64
}

// NewPlaybookStore creates a PlaybookStore initialized with the given preset
// at Epoch = 1. Invalid IDs fall back safely to PlaybookBalanced.
func NewPlaybookStore(initial PlaybookID) *PlaybookStore {
	if !initial.Valid() {
		initial = PlaybookBalanced
	}
	pb := DefaultPlaybooks[initial]
	pb.Epoch = 1

	s := &PlaybookStore{epoch: 1}
	s.current.Store(&pb)
	return s
}

// Load returns the currently active immutable *Playbook via a single wait-free
// atomic pointer load (0 B/op, 0 allocs/op). Callers must treat the returned
// struct as read-only.
func (s *PlaybookStore) Load() *Playbook {
	return s.current.Load()
}

// Swap atomically publishes an immutable copy of DefaultPlaybooks[id] with a
// strictly incremented Epoch.
//
// If id is invalid or already active (cur.ID == id), Swap is a no-op returning
// (cur, false) so steady-state Coach ticks do not trigger unnecessary lazy heap
// re-scoring across Player shards.
func (s *PlaybookStore) Swap(id PlaybookID) (*Playbook, bool) {
	if !id.Valid() {
		return s.current.Load(), false
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	cur := s.current.Load()
	if cur != nil && cur.ID == id {
		return cur, false
	}

	s.epoch++
	next := DefaultPlaybooks[id]
	next.Epoch = s.epoch
	s.current.Store(&next)
	return &next, true
}

// SwapCustom atomically publishes a custom immutable Playbook copy with a
// strictly incremented Epoch (useful for ablation sweeps and unit tests).
func (s *PlaybookStore) SwapCustom(pb Playbook) *Playbook {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.epoch++
	next := pb
	next.Epoch = s.epoch
	s.current.Store(&next)
	return &next
}
