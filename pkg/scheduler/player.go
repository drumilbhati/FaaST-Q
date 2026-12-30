package scheduler

import (
	"math"
	"sync"
	"sync/atomic"
)

const (
	// DefaultNumShards is the default shard count K for FaaSTQScheduler's
	// per-function warm-offer queues (shards[fnID % K]).
	DefaultNumShards uint32 = 64

	// MaxRescoreSteps caps lazy PlaybookEpoch re-scoring work per OnArrival so
	// hot-path tail latency stays strictly bounded after atomic Playbook swaps.
	MaxRescoreSteps = 4

	// maxOverloadSkips bounds how many temporarily overloaded valid warm offers
	// popBestWarm will stash on the stack (0 B/op) while checking for an
	// uncongested warm worker before spilling to coldPlacePowerOfK.
	maxOverloadSkips = 4

	// maxColdCandidates caps the stack-allocated Power-of-k candidate buffer
	// (0 B/op) so even ablation sweeps up to ColdK = 8 stay allocation-free.
	maxColdCandidates = 8

	// maxColdProbes caps distinct worker probes per cold arrival (2*k <= 16).
	maxColdProbes = 16
)

// Compile-time assertion that FaaSTQScheduler satisfies Scheduler.
var _ Scheduler = (*FaaSTQScheduler)(nil)

// PlayerConfig parameterizes a FaaSTQScheduler ("The Player") instance.
type PlayerConfig struct {
	Workers         uint32         // Number of workers in the cluster.
	Shards          uint32         // Per-function queue shard count K (default DefaultNumShards = 64).
	InitialPlaybook PlaybookID     // Initial playbook when Playbooks is nil (default PlaybookBalanced).
	Playbooks       *PlaybookStore // Optional shared PlaybookStore owned/swapped by the RL Coach.
	Seed            uint64         // Deterministic PRNG seed for wait-free Power-of-k sampling.
}

// packLoadFree bit-packs predicted active Load (upper 32 bits) and FreeRAMMB
// (lower 32 bits) into one atomic.Uint64 for lock-free cross-shard CAS.
func packLoadFree(load, freeRAM uint32) uint64 {
	return (uint64(load) << 32) | uint64(freeRAM)
}

func unpackLoadFree(v uint64) (load, freeRAM uint32) {
	return uint32(v >> 32), uint32(v)
}

func clampUint32(v uint64) uint32 {
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}

// workerSlot is a cache-line-separated atomic scoreboard entry for one worker,
// eliminating cross-shard lock contention and false sharing.
//
// Cache line 0 holds the hot-path atomics accessed lock-free by OnArrival.
// Cache line 1 holds control-plane synchronization and causal-ordering state
// used only by OFFER/EVICT/STATUS/lifecycle handlers (never touched by OnArrival).
type workerSlot struct {
	loadFree   atomic.Uint64 // bit-packed (Load << 32 | FreeRAMMB)
	totalRAMMB atomic.Uint64 // fixed worker RAM ceiling in MB (0 = dead / uninitialized)
	epoch      atomic.Uint64 // worker-wide crash/timeout/resync invalidation epoch
	_          [40]byte      // pad hot atomics to 64 bytes

	ctrlMu                sync.Mutex
	lastStatusTimestampNs int64
	lastStatusEvictSeq    uint64
	appliedEvictSeq       uint64
	_                     [32]byte // pad control-plane line to 64 bytes
}

func (w *workerSlot) snapshot() WorkerState {
	lf := w.loadFree.Load()
	load, free := unpackLoadFree(lf)
	return WorkerState{
		TotalRAMMB: w.totalRAMMB.Load(),
		FreeRAMMB:  uint64(free),
		Epoch:      w.epoch.Load(),
		Load:       load,
	}
}

// tryReserveWarm atomically verifies worker liveness, WorkerEpoch, and
// Load < maxLoad, then increments Load by 1 with ZERO RAM deduction (idle warm
// sandboxes already account for their memory in worker UsedRAM).
func (w *workerSlot) tryReserveWarm(maxLoad uint32, expectedEpoch uint64) (reserved bool, deadOrStale bool) {
	for {
		if w.totalRAMMB.Load() == 0 || w.epoch.Load() != expectedEpoch {
			return false, true
		}
		old := w.loadFree.Load()
		load, free := unpackLoadFree(old)
		if load >= maxLoad || load == math.MaxUint32 {
			return false, false
		}
		next := packLoadFree(load+1, free)
		if w.loadFree.CompareAndSwap(old, next) {
			if w.totalRAMMB.Load() == 0 || w.epoch.Load() != expectedEpoch {
				if !w.loadFree.CompareAndSwap(next, old) && w.epoch.Load() == expectedEpoch {
					w.decrementLoad()
				}
				return false, true
			}
			return true, false
		}
	}
}

// tryReserveCold atomically enforces the non-overridable Hard RAM Guardrail
// (TotalRAMMB > 0 && FreeRAMMB >= memReqMB) and reserves (Load+1, FreeRAMMB-memReqMB)
// in one CAS so concurrent shards can never double-spend worker RAM.
func (w *workerSlot) tryReserveCold(memReqMB uint32) bool {
	for {
		if w.totalRAMMB.Load() == 0 {
			return false
		}
		old := w.loadFree.Load()
		load, free := unpackLoadFree(old)
		if free < memReqMB || load == math.MaxUint32 {
			return false
		}
		next := packLoadFree(load+1, free-memReqMB)
		if w.loadFree.CompareAndSwap(old, next) {
			if w.totalRAMMB.Load() == 0 {
				// Best-effort undo of our exact transition; MarkWorkerDead
				// zeroes loadFree immediately after setting totalRAMMB=0.
				w.loadFree.CompareAndSwap(next, old)
				return false
			}
			return true
		}
	}
}

// decrementLoad performs a saturating decrement of predicted Load(w) on OFFER.
func (w *workerSlot) decrementLoad() {
	for {
		old := w.loadFree.Load()
		load, free := unpackLoadFree(old)
		if load == 0 {
			return
		}
		if w.loadFree.CompareAndSwap(old, packLoadFree(load-1, free)) {
			return
		}
	}
}

// creditEvictRAM optimistically credits reclaimed EvictEvent.MemMB clamped at
// TotalRAMMB so predicted FreeRAMMB stays drift-bounded between STATUS heartbeats.
func (w *workerSlot) creditEvictRAM(memMB uint32) {
	if memMB == 0 {
		return
	}
	for {
		total := w.totalRAMMB.Load()
		if total == 0 {
			return
		}
		total32 := clampUint32(total)
		old := w.loadFree.Load()
		load, free := unpackLoadFree(old)
		if free >= total32 {
			return
		}
		var newFree uint32
		if memMB >= total32-free {
			newFree = total32
		} else {
			newFree = free + memMB
		}
		if w.loadFree.CompareAndSwap(old, packLoadFree(load, newFree)) {
			return
		}
	}
}

// reconcileStatus updates ground-truth TotalRAMMB, FreeRAMMB, and Load from an
// asynchronous STATUS heartbeat without bumping worker-wide Epoch, enforcing
// causal ordering with EVICT deltas so reclaimed RAM is never double-credited.
func (w *workerSlot) reconcileStatus(st WorkerStatus) {
	w.ctrlMu.Lock()
	defer w.ctrlMu.Unlock()

	if st.EvictSeq < w.lastStatusEvictSeq {
		return
	}
	if st.TimestampNs > 0 && st.TimestampNs < w.lastStatusTimestampNs {
		return
	}
	if st.EvictSeq > w.lastStatusEvictSeq {
		w.lastStatusEvictSeq = st.EvictSeq
	}
	if st.EvictSeq > w.appliedEvictSeq {
		w.appliedEvictSeq = st.EvictSeq
	}
	if st.TimestampNs > w.lastStatusTimestampNs {
		w.lastStatusTimestampNs = st.TimestampNs
	}

	if st.TotalRAMMB == 0 {
		w.totalRAMMB.Store(0)
		w.loadFree.Store(0)
		return
	}

	free := st.FreeRAMMB
	if free > st.TotalRAMMB {
		free = st.TotalRAMMB
	}
	// Publish loadFree before totalRAMMB so a previously dead/uninitialized
	// worker never becomes visible with stale RAM headroom.
	w.loadFree.Store(packLoadFree(st.Load, clampUint32(free)))
	w.totalRAMMB.Store(st.TotalRAMMB)
}

// workerIdleCount scopes a worker's per-function idle sandbox count to the
// worker's generation epoch so BumpWorkerEpoch / MarkWorkerDead never leak
// pre-resync counts into a newer generation without scanning any shards.
type workerIdleCount struct {
	epoch uint64
	count uint32
}

// fnQueue holds the per-function warm min-heap and epoch-scoped
// per-(fnID, workerID) idle sandbox counts inside one shard.
type fnQueue struct {
	heap      warmHeap
	idleCount map[uint32]workerIdleCount // workerID -> epoch-scoped idle warm sandbox count for this fnID
}

type shard struct {
	mu  sync.Mutex
	fns map[uint32]*fnQueue
	_   [48]byte // cache-line pad to avoid false sharing across adjacent shards
}

// FaaSTQScheduler is FaaST-Q's fast-path Player: a sharded pull-based
// dispatcher pairing a zero-allocation []WarmOffer min-heap, two-level lazy
// invalidation, bounded lazy PlaybookEpoch re-scoring, cross-shard atomic CAS
// scoreboard reservations, and constant-time Power-of-k cold placement with a
// non-overridable Hard RAM Guardrail.
type FaaSTQScheduler struct {
	workers   []workerSlot
	shards    []shard
	playbooks *PlaybookStore
	seed      uint64
	rngSeq    atomic.Uint64
}

// NewFaaSTQScheduler constructs a FaaSTQScheduler from cfg.
func NewFaaSTQScheduler(cfg PlayerConfig) *FaaSTQScheduler {
	numShards := cfg.Shards
	if numShards == 0 {
		numShards = DefaultNumShards
	}

	pbStore := cfg.Playbooks
	if pbStore == nil {
		initID := cfg.InitialPlaybook
		if !initID.Valid() {
			initID = PlaybookBalanced
		}
		pbStore = NewPlaybookStore(initID)
	}

	shards := make([]shard, numShards)
	for i := range shards {
		shards[i].fns = make(map[uint32]*fnQueue)
	}

	return &FaaSTQScheduler{
		workers:   make([]workerSlot, cfg.Workers),
		shards:    shards,
		playbooks: pbStore,
		seed:      cfg.Seed,
	}
}

// NewFaaSTQStatic constructs a static-Balanced FaaSTQScheduler (no RL Coach)
// matching faastq-sim's policyFactory(workers, seed) signature.
func NewFaaSTQStatic(workers uint32, seed uint64) *FaaSTQScheduler {
	return NewFaaSTQScheduler(PlayerConfig{
		Workers:         workers,
		Shards:          DefaultNumShards,
		InitialPlaybook: PlaybookBalanced,
		Seed:            seed,
	})
}

// Playbooks returns the shared PlaybookStore read wait-free on every arrival
// and swapped asynchronously by the slow-loop Coach.
func (s *FaaSTQScheduler) Playbooks() *PlaybookStore {
	return s.playbooks
}

// MarkWorkerDead marks workerID unhealthy (TotalRAMMB = 0, FreeRAMMB = 0,
// Load = 0) and bumps its worker-wide Epoch so all pending warm offers from
// workerID are lazily discarded in O(1). Returns the new Epoch (0 if invalid).
func (s *FaaSTQScheduler) MarkWorkerDead(workerID uint32) uint64 {
	if int(workerID) >= len(s.workers) {
		return 0
	}
	slot := &s.workers[workerID]
	slot.ctrlMu.Lock()
	slot.totalRAMMB.Store(0)
	newEpoch := slot.epoch.Add(1)
	slot.loadFree.Store(0)
	slot.lastStatusTimestampNs = 0
	slot.lastStatusEvictSeq = 0
	slot.appliedEvictSeq = 0
	slot.ctrlMu.Unlock()
	return newEpoch
}

// BumpWorkerEpoch increments workerID's worker-wide invalidation generation
// (used on worker reconnect resync) so pre-resync warm offers are lazily
// discarded without wiping worker RAM metadata. Returns the new Epoch.
func (s *FaaSTQScheduler) BumpWorkerEpoch(workerID uint32) uint64 {
	if int(workerID) >= len(s.workers) {
		return 0
	}
	slot := &s.workers[workerID]
	slot.ctrlMu.Lock()
	newEpoch := slot.epoch.Add(1)
	slot.lastStatusTimestampNs = 0
	slot.lastStatusEvictSeq = 0
	slot.appliedEvictSeq = 0
	slot.ctrlMu.Unlock()
	return newEpoch
}

// WorkerSnapshot returns a lock-free read-only snapshot of workerID's
// scoreboard state. Returns (WorkerState{}, false) if workerID is out of range.
func (s *FaaSTQScheduler) WorkerSnapshot(workerID uint32) (WorkerState, bool) {
	if int(workerID) >= len(s.workers) {
		return WorkerState{}, false
	}
	return s.workers[workerID].snapshot(), true
}

// ClusterAvgRAMUsage computes the mean RAM utilization ratio in [0, 1] across
// all healthy workers (TotalRAMMB > 0). Intended for the slow-loop Coach only;
// never invoked on the dispatch hot path.
func (s *FaaSTQScheduler) ClusterAvgRAMUsage() float64 {
	var sum float64
	var healthy int
	for i := range s.workers {
		ws := s.workers[i].snapshot()
		if ws.TotalRAMMB == 0 {
			continue
		}
		healthy++
		if ws.FreeRAMMB < ws.TotalRAMMB {
			sum += float64(ws.TotalRAMMB-ws.FreeRAMMB) / float64(ws.TotalRAMMB)
		}
	}
	if healthy == 0 {
		return 0
	}
	return sum / float64(healthy)
}

// OnArrival routes an incoming invocation synchronously on the zero-allocation
// hot path:
//  1. Wait-free load of the active immutable *Playbook.
//  2. Sharded popBestWarm with two-level lazy deletion, warm spillover load
//     guardrail (0 RAM deduction), and bounded lazy PlaybookEpoch re-scoring.
//  3. Constant-time O(k) Power-of-k cold placement enforcing the
//     non-overridable Hard RAM Guardrail (FreeRAMMB >= req.MemReqMB).
func (s *FaaSTQScheduler) OnArrival(req Request) Decision {
	if len(s.workers) == 0 {
		return Decision{Rejected: true, Reason: RejectNoWorkers}
	}
	if req.MemReqMB == 0 {
		return Decision{Rejected: true, Reason: RejectInvalidRequest}
	}

	pb := s.playbooks.Load()
	if pb == nil {
		pb = &DefaultPlaybooks[PlaybookBalanced]
	}

	if wID, ok := s.popBestWarm(req.FnID, pb); ok {
		return Decision{
			WorkerID: wID,
			TTLScale: pb.TTLScale,
			IsWarm:   true,
		}
	}

	if wID, ok := s.coldPlacePowerOfK(pb, req.MemReqMB); ok {
		return Decision{
			WorkerID: wID,
			TTLScale: pb.TTLScale,
			IsWarm:   false,
		}
	}

	return Decision{
		Rejected: true,
		Reason:   RejectInsufficientRAM,
	}
}

// popBestWarm selects and reserves the best valid warm offer for fnID inside
// shards[fnID % K] with strictly bounded work and 0 B/op allocations.
func (s *FaaSTQScheduler) popBestWarm(fnID uint32, pb *Playbook) (uint32, bool) {
	sh := &s.shards[fnID%uint32(len(s.shards))]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	q := sh.fns[fnID]
	if q == nil || q.heap.len() == 0 {
		return 0, false
	}

	maxLoad := pb.SpilloverLoadThresh
	if maxLoad == 0 {
		maxLoad = 1
	}

	var overloaded [maxOverloadSkips]WarmOffer
	nOverloaded := 0
	rescoreSteps := 0

	for q.heap.len() > 0 {
		top := q.heap.peek()
		slot := &s.workers[top.WorkerID]
		ws := slot.snapshot()

		// Two-level lazy deletion:
		//   Level 1: Worker-wide liveness & WorkerEpoch (crash / timeout / resync)
		//   Level 2: Epoch-scoped shard-local per-(fnID, workerID) idle count (single-fn eviction)
		// Stale heap entries are popped without decrementing q.idleCount because
		// their epoch's count may already have been superseded or removed.
		ic := q.idleCount[top.WorkerID]
		if ws.TotalRAMMB == 0 || top.WorkerEpoch != ws.Epoch || ic.epoch != top.WorkerEpoch || ic.count == 0 {
			q.heap.pop()
			continue
		}

		// Bounded lazy PlaybookEpoch re-scoring (in-place siftDown, <= MaxRescoreSteps).
		if top.PlaybookEpoch < pb.Epoch && rescoreSteps < MaxRescoreSteps {
			rescoreSteps++
			top.Score = scoreWorker(ws, pb)
			top.PlaybookEpoch = pb.Epoch
			q.heap.replaceTop(top)
			continue
		}

		// Warm reuse allocates 0 additional RAM (already resident in UsedRAM);
		// enforce only liveness + active load < SpilloverLoadThresh via CAS.
		reserved, deadOrStale := slot.tryReserveWarm(maxLoad, top.WorkerEpoch)
		if reserved {
			q.heap.pop()
			ic.count--
			q.idleCount[top.WorkerID] = ic
			for i := 0; i < nOverloaded; i++ {
				q.heap.push(overloaded[i])
			}
			return top.WorkerID, true
		}
		if deadOrStale {
			q.heap.pop()
			continue
		}

		// Valid warm offer on a temporarily overloaded worker: stash on stack
		// (0 allocs) so we can check other warm workers without losing it.
		// Share MaxRescoreSteps across both re-scoring paths; preserve the
		// offer verbatim when the re-score budget is exhausted.
		popped := q.heap.pop()
		if rescoreSteps < MaxRescoreSteps {
			rescoreSteps++
			popped.Score = scoreWorker(ws, pb)
			popped.PlaybookEpoch = pb.Epoch
		}
		overloaded[nOverloaded] = popped
		nOverloaded++
		if nOverloaded == maxOverloadSkips {
			break
		}
	}

	for i := 0; i < nOverloaded; i++ {
		q.heap.push(overloaded[i])
	}
	return 0, false
}

type coldCandidate struct {
	workerID uint32
	score    uint32
	load     uint32
	ramRatio uint32
	lowLoad  bool
}

func isBetterColdCandidate(a, b coldCandidate, packAtLowLoad bool) bool {
	if packAtLowLoad {
		if a.lowLoad != b.lowLoad {
			return a.lowLoad
		}
		if a.lowLoad {
			// Tight bin-packing at low load: prefer higher usedRAMRatio to keep
			// other nodes free for large 1–2 GB functions.
			if a.ramRatio != b.ramRatio {
				return a.ramRatio > b.ramRatio
			}
			if a.load != b.load {
				return a.load < b.load
			}
			return a.score < b.score
		}
	}
	if a.score != b.score {
		return a.score < b.score
	}
	return a.load < b.load
}

// coldPlacePowerOfK performs constant-time O(k) random worker sampling using a
// wait-free deterministic SplitMix64 generator, strictly enforcing the
// non-overridable Hard RAM Guardrail (FreeRAMMB >= memReqMB) via atomic CAS.
func (s *FaaSTQScheduler) coldPlacePowerOfK(pb *Playbook, memReqMB uint32) (uint32, bool) {
	numWorkers := uint32(len(s.workers))
	k := int(pb.ColdK)
	if k < 1 {
		k = 2
	}
	if k > maxColdCandidates {
		k = maxColdCandidates
	}

	maxProbes := 2 * k
	if maxProbes > maxColdProbes {
		maxProbes = maxColdProbes
	}
	if uint32(maxProbes) > numWorkers {
		maxProbes = int(numWorkers)
	}

	lowLoadCutoff := pb.SpilloverLoadThresh / 2
	if lowLoadCutoff == 0 {
		lowLoadCutoff = 1
	}

	// Single atomic increment seeds a local stack SplitMix64 stream (0 B/op,
	// deterministic under single-threaded sim, minimal contention in parallel).
	seq := s.rngSeq.Add(1)
	rngState := splitMix64(s.seed ^ seq)

	var tried [maxColdProbes]uint32
	nTried := 0

	var cands [maxColdCandidates]coldCandidate
	nCands := 0

	reqMB64 := uint64(memReqMB)

	for probe := 0; probe < maxProbes && nCands < k; probe++ {
		rngState = splitMix64(rngState)
		wID := uint32(rngState % uint64(numWorkers))

		// Advance past any already-probed worker within our tiny stack window
		// so probes inspect distinct workers without allocating a map.
		for dup := 0; dup < nTried; dup++ {
			if tried[dup] == wID {
				wID++
				if wID == numWorkers {
					wID = 0
				}
				dup = -1
			}
		}
		tried[nTried] = wID
		nTried++

		ws := s.workers[wID].snapshot()
		// Non-overridable Hard RAM Guardrail pre-filter.
		if ws.TotalRAMMB == 0 || ws.FreeRAMMB < reqMB64 || ws.Load == math.MaxUint32 {
			continue
		}

		cand := coldCandidate{
			workerID: wID,
			score:    scoreWorker(ws, pb),
			load:     ws.Load,
			ramRatio: uint32(usedRAMRatioFixed(ws.TotalRAMMB, ws.FreeRAMMB)),
			lowLoad:  ws.Load < lowLoadCutoff,
		}

		// Insertion-sort into cands[:nCands+1] (<= 8 elements, 0 allocs).
		pos := nCands
		for pos > 0 && isBetterColdCandidate(cand, cands[pos-1], pb.PackAtLowLoad) {
			cands[pos] = cands[pos-1]
			pos--
		}
		cands[pos] = cand
		nCands++
	}

	// Attempt atomic CAS reservation in ranked order; retrying remaining
	// gathered candidates handles benign cross-shard races in O(k).
	for i := 0; i < nCands; i++ {
		if s.workers[cands[i].workerID].tryReserveCold(memReqMB) {
			return cands[i].workerID, true
		}
	}
	return 0, false
}

// OnWorkerOffer validates the offer's worker generation before decrementing
// predicted worker Load(w) and pushing one WarmOffer into shards[ev.FnID % K]
// with an epoch-scoped per-(fnID, workerID) idle count.
func (s *FaaSTQScheduler) OnWorkerOffer(ev OfferEvent) {
	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	slot := &s.workers[ev.WorkerID]
	slot.ctrlMu.Lock()
	if slot.totalRAMMB.Load() == 0 || ev.WorkerEpoch != slot.epoch.Load() {
		slot.ctrlMu.Unlock()
		return
	}
	slot.decrementLoad()
	ws := slot.snapshot()

	pb := s.playbooks.Load()
	if pb == nil {
		pb = &DefaultPlaybooks[PlaybookBalanced]
	}
	score := scoreWorker(ws, pb)

	sh := &s.shards[ev.FnID%uint32(len(s.shards))]
	sh.mu.Lock()
	q := sh.fns[ev.FnID]
	if q == nil {
		q = &fnQueue{
			idleCount: make(map[uint32]workerIdleCount, 4),
		}
		sh.fns[ev.FnID] = q
	}
	ic := q.idleCount[ev.WorkerID]
	if ic.epoch < ev.WorkerEpoch {
		ic = workerIdleCount{epoch: ev.WorkerEpoch, count: 1}
	} else if ic.epoch == ev.WorkerEpoch {
		ic.count++
	} else {
		sh.mu.Unlock()
		slot.ctrlMu.Unlock()
		return
	}
	q.idleCount[ev.WorkerID] = ic
	q.heap.push(WarmOffer{
		WorkerEpoch:   ev.WorkerEpoch,
		PlaybookEpoch: pb.Epoch,
		Score:         score,
		WorkerID:      ev.WorkerID,
	})
	sh.mu.Unlock()
	slot.ctrlMu.Unlock()
}

// OnWorkerEvict validates EvictEvent.WorkerEpoch against the current worker
// generation, applies reclaimed EvictEvent.MemMB at most once in causal order
// with WorkerStatus snapshots, and always invalidates the epoch-scoped
// per-(fnID, workerID) idle count inside shards[ev.FnID % K] without bumping
// worker-wide Epoch or scanning any heap.
func (s *FaaSTQScheduler) OnWorkerEvict(ev EvictEvent) {
	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	slot := &s.workers[ev.WorkerID]
	slot.ctrlMu.Lock()
	if slot.totalRAMMB.Load() == 0 || ev.WorkerEpoch != slot.epoch.Load() {
		slot.ctrlMu.Unlock()
		return
	}

	shouldCreditRAM := false
	if ev.EvictSeq > 0 {
		if ev.EvictSeq > slot.appliedEvictSeq {
			slot.appliedEvictSeq = ev.EvictSeq
			shouldCreditRAM = true
		}
	} else if slot.appliedEvictSeq == 0 {
		shouldCreditRAM = true
	}
	if shouldCreditRAM {
		slot.creditEvictRAM(ev.MemMB)
	}

	sh := &s.shards[ev.FnID%uint32(len(s.shards))]
	sh.mu.Lock()
	if q := sh.fns[ev.FnID]; q != nil {
		if ic, ok := q.idleCount[ev.WorkerID]; ok {
			if ic.epoch < ev.WorkerEpoch {
				q.idleCount[ev.WorkerID] = workerIdleCount{epoch: ev.WorkerEpoch, count: 0}
			} else if ic.epoch == ev.WorkerEpoch && ic.count > 0 {
				ic.count--
				q.idleCount[ev.WorkerID] = ic
			}
		}
	}
	sh.mu.Unlock()
	slot.ctrlMu.Unlock()
}

// OnWorkerStatus reconciles predicted worker Load and FreeRAMMB against
// periodic worker heartbeats without bumping worker-wide Epoch.
func (s *FaaSTQScheduler) OnWorkerStatus(st WorkerStatus) {
	if int(st.WorkerID) >= len(s.workers) {
		return
	}
	s.workers[st.WorkerID].reconcileStatus(st)
}
