package scheduler

import (
	"math"
	"math/rand/v2"
	"sort"
	"sync"
)

const (
	// DefaultBaselineTTLScale is the fixed TTL multiplier emitted by static
	// baselines (no RL Coach dynamic TTL scaling).
	DefaultBaselineTTLScale float32 = 1.0

	// DefaultCHBLLoadFactor is the bounded-load multiplier c = 1.25 specified
	// in docs/EVALUATION_METHODOLOGY.md §2.1.
	DefaultCHBLLoadFactor = 1.25

	// DefaultHashRingVNodes is the virtual node count per worker (v = 128)
	// used by CH-BL and Hermod-style Hybrid consistent hash rings.
	DefaultHashRingVNodes = 128

	// DefaultHermodSpilloverThresh is the active load threshold T_high = 8
	// above which Hermod-style Hybrid spills warm affinity hits to global
	// least-loaded fallback (docs/EVALUATION_METHODOLOGY.md §2.4).
	DefaultHermodSpilloverThresh uint32 = 8
)

// Compile-time assertions that all 5 static baselines satisfy Scheduler.
var (
	_ Scheduler = (*CHBLScheduler)(nil)
	_ Scheduler = (*LeastLoadedScheduler)(nil)
	_ Scheduler = (*GreedyPackingScheduler)(nil)
	_ Scheduler = (*HermodHybridScheduler)(nil)
	_ Scheduler = (*VanillaHikuScheduler)(nil)
)

// splitMix64 performs deterministic 64-bit Stafford variant 13 mixing with
// uniform avalanche across sequential integer IDs and zero heap allocations.
func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func hashFnID(fnID uint32) uint64 {
	return splitMix64(uint64(fnID) ^ 0x517cc1b727220a95)
}

func hashVNode(workerID, replica uint32) uint64 {
	return splitMix64((uint64(workerID) << 32) | uint64(replica))
}

type ringNode struct {
	hash     uint64
	workerID uint32
}

type consistentRing struct {
	nodes []ringNode
}

func newConsistentRing(workers uint32, vnodes int) consistentRing {
	if workers == 0 {
		return consistentRing{}
	}
	if vnodes <= 0 {
		vnodes = DefaultHashRingVNodes
	}

	nodes := make([]ringNode, 0, int(workers)*vnodes)
	for w := uint32(0); w < workers; w++ {
		for r := uint32(0); r < uint32(vnodes); r++ {
			nodes = append(nodes, ringNode{
				hash:     hashVNode(w, r),
				workerID: w,
			})
		}
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].hash != nodes[j].hash {
			return nodes[i].hash < nodes[j].hash
		}
		return nodes[i].workerID < nodes[j].workerID
	})
	return consistentRing{nodes: nodes}
}

func (r *consistentRing) startIndex(key uint64) int {
	n := len(r.nodes)
	if n == 0 {
		return 0
	}
	idx := sort.Search(n, func(i int) bool {
		return r.nodes[i].hash >= key
	})
	if idx == n {
		return 0
	}
	return idx
}

type baselineWorker struct {
	totalRAMMB uint64
	freeRAMMB  uint64
	load       uint32
}

// baselineCore provides the shared thread-safe, drift-bounded optimistic
// scoreboard and deterministic seeded tie-breaking used by all 5 baselines.
type baselineCore struct {
	mu        sync.Mutex
	workers   []baselineWorker
	totalLoad uint64
	rng       *rand.Rand
}

func newBaselineCore(workers uint32, seed uint64) baselineCore {
	return baselineCore{
		workers: make([]baselineWorker, workers),
		rng:     rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
	}
}

func (c *baselineCore) validateRequestLocked(req Request) (Decision, bool) {
	if len(c.workers) == 0 {
		return Decision{Rejected: true, Reason: RejectNoWorkers}, false
	}
	if req.MemReqMB == 0 {
		return Decision{Rejected: true, Reason: RejectInvalidRequest}, false
	}
	return Decision{}, true
}

// recordWarmDispatchLocked updates predicted load for a warm sandbox reuse.
// Idle warm sandboxes already occupy UsedRAM, so 0 additional RAM is deducted.
func (c *baselineCore) recordWarmDispatchLocked(wID uint32) {
	c.workers[wID].load++
	c.totalLoad++
}

// recordColdDispatchLocked updates predicted load and optimistically reserves
// memReqMB on the target worker for a cold dispatch.
func (c *baselineCore) recordColdDispatchLocked(wID uint32, memReqMB uint32) {
	w := &c.workers[wID]
	w.load++
	c.totalLoad++
	reqMB := uint64(memReqMB)
	if w.freeRAMMB >= reqMB {
		w.freeRAMMB -= reqMB
	} else {
		w.freeRAMMB = 0
	}
}

// decrementLoadLocked performs a saturating decrement of predicted Load(w)
// when an execution completes and emits OFFER.
func (c *baselineCore) decrementLoadLocked(wID uint32) {
	if int(wID) >= len(c.workers) {
		return
	}
	w := &c.workers[wID]
	if w.load > 0 {
		w.load--
		if c.totalLoad > 0 {
			c.totalLoad--
		}
	}
}

// creditEvictRAMLocked optimistically credits freed sandbox RAM on EVICT,
// clamped at TotalRAMMB so drift stays bounded between STATUS heartbeats.
func (c *baselineCore) creditEvictRAMLocked(wID uint32, memMB uint32) {
	if int(wID) >= len(c.workers) {
		return
	}
	w := &c.workers[wID]
	if w.totalRAMMB == 0 {
		return
	}
	add := uint64(memMB)
	if w.freeRAMMB >= w.totalRAMMB || add >= w.totalRAMMB-w.freeRAMMB {
		w.freeRAMMB = w.totalRAMMB
	} else {
		w.freeRAMMB += add
	}
}

// reconcileStatusLocked reconciles predicted load and free RAM against ground
// truth from a periodic worker STATUS heartbeat.
func (c *baselineCore) reconcileStatusLocked(st WorkerStatus) {
	if int(st.WorkerID) >= len(c.workers) {
		return
	}
	w := &c.workers[st.WorkerID]
	c.totalLoad = c.totalLoad - uint64(w.load) + uint64(st.Load)
	w.totalRAMMB = st.TotalRAMMB
	free := st.FreeRAMMB
	if free > st.TotalRAMMB {
		free = st.TotalRAMMB
	}
	w.freeRAMMB = free
	w.load = st.Load
}

// pickLeastLoadedLocked selects uniformly at random (via single-pass reservoir
// sampling using the seeded RNG) among all workers minimizing active Load(w).
// Caller must hold c.mu and ensure len(c.workers) > 0.
func (c *baselineCore) pickLeastLoadedLocked() uint32 {
	minLoad := c.workers[0].load
	chosen := uint32(0)
	ties := 1
	for i := 1; i < len(c.workers); i++ {
		load := c.workers[i].load
		if load < minLoad {
			minLoad = load
			chosen = uint32(i)
			ties = 1
		} else if load == minLoad {
			ties++
			if c.rng.IntN(ties) == 0 {
				chosen = uint32(i)
			}
		}
	}
	return chosen
}

// OnWorkerOffer saturating-decrements predicted worker Load(w).
func (c *baselineCore) OnWorkerOffer(ev OfferEvent) {
	c.mu.Lock()
	c.decrementLoadLocked(ev.WorkerID)
	c.mu.Unlock()
}

// OnWorkerEvict credits EvictEvent.MemMB back to predicted FreeRAMMB (clamped
// at TotalRAMMB).
func (c *baselineCore) OnWorkerEvict(ev EvictEvent) {
	c.mu.Lock()
	c.creditEvictRAMLocked(ev.WorkerID, ev.MemMB)
	c.mu.Unlock()
}

// OnWorkerStatus reconciles predicted Load and FreeRAMMB with ground truth.
func (c *baselineCore) OnWorkerStatus(st WorkerStatus) {
	c.mu.Lock()
	c.reconcileStatusLocked(st)
	c.mu.Unlock()
}

// ---------------------------------------------------------------------------
// 1. Consistent Hashing with Bounded Loads (CH-BL, c = 1.25, v = 128)
// ---------------------------------------------------------------------------

// CHBLScheduler implements Consistent Hashing with Bounded Loads per
// docs/EVALUATION_METHODOLOGY.md §2.1.
type CHBLScheduler struct {
	baselineCore
	ring         consistentRing
	loadFactor   float64
	exactDefault bool
	seenGen      []uint32
	walkGen      uint32
}

// NewCHBL constructs a CH-BL baseline with default c = 1.25 and v = 128 virtual
// nodes per worker.
func NewCHBL(workers uint32, seed uint64) *CHBLScheduler {
	return NewCHBLWithConfig(workers, DefaultHashRingVNodes, DefaultCHBLLoadFactor, seed)
}

// NewCHBLWithConfig constructs a CH-BL baseline with explicit virtual node
// count and bounded-load factor c (>= 1.0).
func NewCHBLWithConfig(workers uint32, vnodes int, loadFactor float64, seed uint64) *CHBLScheduler {
	if vnodes <= 0 {
		vnodes = DefaultHashRingVNodes
	}
	if math.IsNaN(loadFactor) || math.IsInf(loadFactor, 0) || loadFactor < 1.0 {
		loadFactor = DefaultCHBLLoadFactor
	}
	return &CHBLScheduler{
		baselineCore: newBaselineCore(workers, seed),
		ring:         newConsistentRing(workers, vnodes),
		loadFactor:   loadFactor,
		exactDefault: loadFactor == DefaultCHBLLoadFactor,
		seenGen:      make([]uint32, workers),
	}
}

func (s *CHBLScheduler) capacityBoundLocked() uint64 {
	w := uint64(len(s.workers))
	n := s.totalLoad + 1
	var capVal uint64
	if s.exactDefault {
		// Exact integer ceiling for c = 1.25 = 5/4: ceil(5*(L_total+1) / (4*|W|)).
		den := 4 * w
		capVal = (5*n + den - 1) / den
	} else {
		capVal = uint64(math.Ceil(s.loadFactor * float64(n) / float64(w)))
	}
	if capVal < 1 {
		return 1
	}
	return capVal
}

// OnArrival hashes fnID onto the ring and walks clockwise to the first distinct
// worker with Load(w) < ceil(c * (L_total + 1) / |W|), wrapping to global min
// Load(w) with seeded uniform random tie-breaking if all workers are at bound.
func (s *CHBLScheduler) OnArrival(req Request) Decision {
	s.mu.Lock()
	defer s.mu.Unlock()

	if dec, ok := s.validateRequestLocked(req); !ok {
		return dec
	}

	capBound := s.capacityBoundLocked()
	s.walkGen++
	if s.walkGen == 0 {
		clear(s.seenGen)
		s.walkGen = 1
	}

	nodes := s.ring.nodes
	nNodes := len(nodes)
	start := s.ring.startIndex(hashFnID(req.FnID))
	visited := 0
	numWorkers := len(s.workers)

	for step := 0; step < nNodes && visited < numWorkers; step++ {
		idx := start + step
		if idx >= nNodes {
			idx -= nNodes
		}
		wID := nodes[idx].workerID
		if s.seenGen[wID] == s.walkGen {
			continue
		}
		s.seenGen[wID] = s.walkGen
		visited++

		if uint64(s.workers[wID].load) < capBound {
			s.recordColdDispatchLocked(wID, req.MemReqMB)
			return Decision{
				WorkerID: wID,
				TTLScale: DefaultBaselineTTLScale,
				IsWarm:   false,
			}
		}
	}

	// Wrap fallback: all workers are at or above capBound.
	chosen := s.pickLeastLoadedLocked()
	s.recordColdDispatchLocked(chosen, req.MemReqMB)
	return Decision{
		WorkerID: chosen,
		TTLScale: DefaultBaselineTTLScale,
		IsWarm:   false,
	}
}

// ---------------------------------------------------------------------------
// 2. Least-Loaded (Global O(|W|) Min Active Connections)
// ---------------------------------------------------------------------------

// LeastLoadedScheduler implements the global least-connections baseline per
// docs/EVALUATION_METHODOLOGY.md §2.2.
type LeastLoadedScheduler struct {
	baselineCore
}

// NewLeastLoaded constructs a global Least-Loaded baseline scheduler.
func NewLeastLoaded(workers uint32, seed uint64) *LeastLoadedScheduler {
	return &LeastLoadedScheduler{
		baselineCore: newBaselineCore(workers, seed),
	}
}

// OnArrival scans all workers and selects uniformly at random (seeded) among
// workers minimizing active Load(w).
func (s *LeastLoadedScheduler) OnArrival(req Request) Decision {
	s.mu.Lock()
	defer s.mu.Unlock()

	if dec, ok := s.validateRequestLocked(req); !ok {
		return dec
	}

	chosen := s.pickLeastLoadedLocked()
	s.recordColdDispatchLocked(chosen, req.MemReqMB)
	return Decision{
		WorkerID: chosen,
		TTLScale: DefaultBaselineTTLScale,
		IsWarm:   false,
	}
}

// ---------------------------------------------------------------------------
// 3. Greedy Packing (RAM-Aware Best-Fit Bin-Packing with Admission Guardrail)
// ---------------------------------------------------------------------------

// warmTracker tracks advertised idle sandbox counts per (fnID, workerID).
type warmTracker struct {
	counts map[uint32]map[uint32]uint32
}

func newWarmTracker() warmTracker {
	return warmTracker{counts: make(map[uint32]map[uint32]uint32)}
}

func (t *warmTracker) add(fnID, workerID uint32) {
	perWorker := t.counts[fnID]
	if perWorker == nil {
		perWorker = make(map[uint32]uint32)
		t.counts[fnID] = perWorker
	}
	perWorker[workerID]++
}

func (t *warmTracker) consume(fnID, workerID uint32) bool {
	perWorker := t.counts[fnID]
	if perWorker == nil || perWorker[workerID] == 0 {
		return false
	}
	if perWorker[workerID] == 1 {
		delete(perWorker, workerID)
		if len(perWorker) == 0 {
			delete(t.counts, fnID)
		}
	} else {
		perWorker[workerID]--
	}
	return true
}

// GreedyPackingScheduler implements the RAM-aware best-fit bin-packing baseline
// per docs/EVALUATION_METHODOLOGY.md §2.3.
type GreedyPackingScheduler struct {
	baselineCore
	warm warmTracker
}

// NewGreedyPacking constructs a Greedy Packing baseline scheduler.
func NewGreedyPacking(workers uint32, seed uint64) *GreedyPackingScheduler {
	return &GreedyPackingScheduler{
		baselineCore: newBaselineCore(workers, seed),
		warm:         newWarmTracker(),
	}
}

// OnWorkerOffer decrements predicted Load(w) and records the idle sandbox so
// best-fit dispatches that land on an existing warm sandbox do not double-deduct
// FreeRAMMB on the predicted scoreboard.
func (s *GreedyPackingScheduler) OnWorkerOffer(ev OfferEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	s.decrementLoadLocked(ev.WorkerID)
	s.warm.add(ev.FnID, ev.WorkerID)
}

// OnWorkerEvict credits EvictEvent.MemMB and removes one idle sandbox record
// for (ev.FnID, ev.WorkerID).
func (s *GreedyPackingScheduler) OnWorkerEvict(ev EvictEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	s.creditEvictRAMLocked(ev.WorkerID, ev.MemMB)
	s.warm.consume(ev.FnID, ev.WorkerID)
}

// OnArrival filters workers satisfying FreeRAMMB >= req.MemReqMB (returning
// RejectInsufficientRAM if none fit), minimizes residual free RAM
// (FreeRAMMB - req.MemReqMB), and breaks ties by min Load(w) then seeded
// uniform random selection.
func (s *GreedyPackingScheduler) OnArrival(req Request) Decision {
	s.mu.Lock()
	defer s.mu.Unlock()

	if dec, ok := s.validateRequestLocked(req); !ok {
		return dec
	}

	reqMB := uint64(req.MemReqMB)
	found := false
	var chosen uint32
	var bestResidual uint64
	var bestLoad uint32
	ties := 0

	for i := range s.workers {
		w := &s.workers[i]
		if w.freeRAMMB < reqMB {
			continue
		}
		residual := w.freeRAMMB - reqMB
		if !found || residual < bestResidual || (residual == bestResidual && w.load < bestLoad) {
			found = true
			chosen = uint32(i)
			bestResidual = residual
			bestLoad = w.load
			ties = 1
		} else if residual == bestResidual && w.load == bestLoad {
			ties++
			if s.rng.IntN(ties) == 0 {
				chosen = uint32(i)
			}
		}
	}

	if !found {
		return Decision{
			Rejected: true,
			Reason:   RejectInsufficientRAM,
		}
	}

	if s.warm.consume(req.FnID, chosen) {
		s.recordWarmDispatchLocked(chosen)
		return Decision{
			WorkerID: chosen,
			TTLScale: DefaultBaselineTTLScale,
			IsWarm:   true,
		}
	}

	s.recordColdDispatchLocked(chosen, req.MemReqMB)
	return Decision{
		WorkerID: chosen,
		TTLScale: DefaultBaselineTTLScale,
		IsWarm:   false,
	}
}

// ---------------------------------------------------------------------------
// 4. Hermod-style Static Hybrid (Ring-Order Warm Affinity + Spillover Fallback)
// ---------------------------------------------------------------------------

// HermodHybridScheduler implements the Hermod-style static hybrid baseline per
// docs/EVALUATION_METHODOLOGY.md §2.4.
type HermodHybridScheduler struct {
	baselineCore
	ring    consistentRing
	tHigh   uint32
	warm    warmTracker
	seenGen []uint32
	walkGen uint32
}

// NewHermodHybrid constructs a Hermod-style Hybrid baseline with default
// spillover threshold T_high = 8 and v = 128 virtual nodes per worker.
func NewHermodHybrid(workers uint32, seed uint64) *HermodHybridScheduler {
	return NewHermodHybridWithThreshold(workers, DefaultHashRingVNodes, DefaultHermodSpilloverThresh, seed)
}

// NewHermodHybridWithThreshold constructs a Hermod-style Hybrid baseline with
// explicit virtual node count and spillover load threshold T_high.
func NewHermodHybridWithThreshold(workers uint32, vnodes int, tHigh uint32, seed uint64) *HermodHybridScheduler {
	if vnodes <= 0 {
		vnodes = DefaultHashRingVNodes
	}
	if tHigh == 0 {
		tHigh = DefaultHermodSpilloverThresh
	}
	return &HermodHybridScheduler{
		baselineCore: newBaselineCore(workers, seed),
		ring:         newConsistentRing(workers, vnodes),
		tHigh:        tHigh,
		warm:         newWarmTracker(),
		seenGen:      make([]uint32, workers),
	}
}

// OnWorkerOffer decrements predicted Load(w) and records an advertised idle
// warm sandbox for (ev.FnID, ev.WorkerID).
func (s *HermodHybridScheduler) OnWorkerOffer(ev OfferEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	s.decrementLoadLocked(ev.WorkerID)
	s.warm.add(ev.FnID, ev.WorkerID)
}

// OnWorkerEvict credits EvictEvent.MemMB and removes one advertised idle warm
// sandbox for (ev.FnID, ev.WorkerID).
func (s *HermodHybridScheduler) OnWorkerEvict(ev EvictEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	s.creditEvictRAMLocked(ev.WorkerID, ev.MemMB)
	s.warm.consume(ev.FnID, ev.WorkerID)
}

// OnArrival scans the deterministic hash-ring affinity ordering aff(fnID) for
// the first worker with an advertised idle warm sandbox and Load(w) < T_high;
// otherwise falls back to global min Load(w) with seeded uniform random ties.
func (s *HermodHybridScheduler) OnArrival(req Request) Decision {
	s.mu.Lock()
	defer s.mu.Unlock()

	if dec, ok := s.validateRequestLocked(req); !ok {
		return dec
	}

	if perWorker := s.warm.counts[req.FnID]; len(perWorker) > 0 {
		s.walkGen++
		if s.walkGen == 0 {
			clear(s.seenGen)
			s.walkGen = 1
		}

		nodes := s.ring.nodes
		nNodes := len(nodes)
		start := s.ring.startIndex(hashFnID(req.FnID))
		visited := 0
		warmChecked := 0
		warmTotal := len(perWorker)
		numWorkers := len(s.workers)

		for step := 0; step < nNodes && visited < numWorkers && warmChecked < warmTotal; step++ {
			idx := start + step
			if idx >= nNodes {
				idx -= nNodes
			}
			wID := nodes[idx].workerID
			if s.seenGen[wID] == s.walkGen {
				continue
			}
			s.seenGen[wID] = s.walkGen
			visited++

			if perWorker[wID] == 0 {
				continue
			}
			warmChecked++
			if s.workers[wID].load < s.tHigh {
				s.warm.consume(req.FnID, wID)
				s.recordWarmDispatchLocked(wID)
				return Decision{
					WorkerID: wID,
					TTLScale: DefaultBaselineTTLScale,
					IsWarm:   true,
				}
			}
		}
	}

	chosen := s.pickLeastLoadedLocked()
	if s.warm.consume(req.FnID, chosen) {
		s.recordWarmDispatchLocked(chosen)
		return Decision{
			WorkerID: chosen,
			TTLScale: DefaultBaselineTTLScale,
			IsWarm:   true,
		}
	}

	s.recordColdDispatchLocked(chosen, req.MemReqMB)
	return Decision{
		WorkerID: chosen,
		TTLScale: DefaultBaselineTTLScale,
		IsWarm:   false,
	}
}

// ---------------------------------------------------------------------------
// 5. Vanilla Hiku (Per-Function Pull Idle Queues PQ_f + Global Least-Connections)
// ---------------------------------------------------------------------------

type hikuOffer struct {
	timestampNs int64
	workerID    uint32
}

// VanillaHikuScheduler implements Algorithm 1 from Akbari & Hauswirth
// (CCGrid 2025, arXiv:2502.15534v2) per docs/EVALUATION_METHODOLOGY.md §2.5.
type VanillaHikuScheduler struct {
	baselineCore
	queues map[uint32][]hikuOffer // fnID -> FIFO idle sandbox offers (PQ_f)
}

// NewVanillaHiku constructs a Vanilla Hiku baseline scheduler.
func NewVanillaHiku(workers uint32, seed uint64) *VanillaHikuScheduler {
	return &VanillaHikuScheduler{
		baselineCore: newBaselineCore(workers, seed),
		queues:       make(map[uint32][]hikuOffer),
	}
}

// OnWorkerOffer decrements predicted Load(w) and appends one idle sandbox
// entry into PQ_f.
func (s *VanillaHikuScheduler) OnWorkerOffer(ev OfferEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	s.decrementLoadLocked(ev.WorkerID)
	s.queues[ev.FnID] = append(s.queues[ev.FnID], hikuOffer{
		timestampNs: ev.TimestampNs,
		workerID:    ev.WorkerID,
	})
}

// OnWorkerEvict credits EvictEvent.MemMB and removes the first matching
// occurrence of ev.WorkerID from PQ_f while preserving FIFO offer order.
func (s *VanillaHikuScheduler) OnWorkerEvict(ev EvictEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(ev.WorkerID) >= len(s.workers) {
		return
	}
	s.creditEvictRAMLocked(ev.WorkerID, ev.MemMB)

	q := s.queues[ev.FnID]
	for i := range q {
		if q[i].workerID == ev.WorkerID {
			copy(q[i:], q[i+1:])
			q = q[:len(q)-1]
			if len(q) == 0 {
				delete(s.queues, ev.FnID)
			} else {
				s.queues[ev.FnID] = q
			}
			return
		}
	}
}

// OnArrival dequeues from PQ_f the idle warm offer with the smallest current
// Load(w) (RAM-blind; ties broken FIFO by OfferEvent.TimestampNs, then lowest
// WorkerID). On a cold miss, falls back to a global O(|W|) least-connections
// scan with seeded uniform random tie-breaking.
func (s *VanillaHikuScheduler) OnArrival(req Request) Decision {
	s.mu.Lock()
	defer s.mu.Unlock()

	if dec, ok := s.validateRequestLocked(req); !ok {
		return dec
	}

	if q := s.queues[req.FnID]; len(q) > 0 {
		bestIdx := 0
		bestOffer := q[0]
		bestLoad := s.workers[bestOffer.workerID].load

		for i := 1; i < len(q); i++ {
			cand := q[i]
			candLoad := s.workers[cand.workerID].load
			if candLoad < bestLoad ||
				(candLoad == bestLoad && cand.timestampNs < bestOffer.timestampNs) ||
				(candLoad == bestLoad && cand.timestampNs == bestOffer.timestampNs && cand.workerID < bestOffer.workerID) {
				bestIdx = i
				bestOffer = cand
				bestLoad = candLoad
			}
		}

		copy(q[bestIdx:], q[bestIdx+1:])
		q = q[:len(q)-1]
		if len(q) == 0 {
			delete(s.queues, req.FnID)
		} else {
			s.queues[req.FnID] = q
		}

		s.recordWarmDispatchLocked(bestOffer.workerID)
		return Decision{
			WorkerID: bestOffer.workerID,
			TTLScale: DefaultBaselineTTLScale,
			IsWarm:   true,
		}
	}

	chosen := s.pickLeastLoadedLocked()
	s.recordColdDispatchLocked(chosen, req.MemReqMB)
	return Decision{
		WorkerID: chosen,
		TTLScale: DefaultBaselineTTLScale,
		IsWarm:   false,
	}
}
