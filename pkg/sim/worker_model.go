package sim

import (
	"fmt"
	"math"
	"time"

	"faastq/pkg/scheduler"
)

// EvictPolicy selects how a worker chooses idle sandboxes to force-evict when
// incoming cold starts exceed FreeRAMMB.
type EvictPolicy uint8

const (
	// EvictLRU evicts the longest-idle sandbox first (used by static baselines).
	EvictLRU EvictPolicy = iota
	// EvictPriority evicts the lowest-utility idle sandbox first using a
	// Greedy-Dual / FaasCache-inspired score: coldBootNs / (memMB * (1 + idleAgeSec)).
	EvictPriority
)

// iatRingSize bounds the per-(worker, fnID) inter-arrival time ring buffer.
const iatRingSize = 16

type iatRing struct {
	samples       [iatRingSize]int64
	lastArrivalNs int64
	count         int
	idx           int
	hasLast       bool
}

func (r *iatRing) record(nowNs int64) {
	if r.hasLast && nowNs >= r.lastArrivalNs {
		r.samples[r.idx] = nowNs - r.lastArrivalNs
		r.idx = (r.idx + 1) % iatRingSize
		if r.count < iatRingSize {
			r.count++
		}
	}
	r.lastArrivalNs = nowNs
	r.hasLast = true
}

// p95Duration returns the raw 95th-percentile recorded IAT, falling back to
// baseTTL when fewer than 2 inter-arrival gaps exist. Bounds [minTTL, maxTTL]
// are applied once by computeTTL after scaling by Decision.TTLScale.
func (r *iatRing) p95Duration(baseTTL time.Duration) time.Duration {
	if r.count < 2 {
		return baseTTL
	}
	var sorted [iatRingSize]int64
	n := r.count
	copy(sorted[:n], r.samples[:n])
	// Insertion sort on <= 16 elements: zero heap allocations, deterministic.
	for i := 1; i < n; i++ {
		key := sorted[i]
		j := i - 1
		for j >= 0 && sorted[j] > key {
			sorted[j+1] = sorted[j]
			j--
		}
		sorted[j+1] = key
	}
	// Nearest-rank 95th percentile index in [0, n-1].
	pIdx := (95*(n-1) + 99) / 100
	if pIdx >= n {
		pIdx = n - 1
	}
	return time.Duration(sorted[pIdx])
}

func clampDuration(d, minD, maxD time.Duration) time.Duration {
	if minD > 0 && d < minD {
		return minD
	}
	if maxD > 0 && d > maxD {
		return maxD
	}
	return d
}

// DefaultColdBootDuration maps function memory footprint to calibrated
// cold-start boot latency per docs/EVALUATION_METHODOLOGY.md §3.2:
// linear scaling from 150 ms (<= 128 MB) to 1200 ms (>= 2048 MB).
func DefaultColdBootDuration(memReqMB uint32) time.Duration {
	const (
		minMB   = 128
		maxMB   = 2048
		minBoot = 150 * time.Millisecond
		maxBoot = 1200 * time.Millisecond
	)
	if memReqMB <= minMB {
		return minBoot
	}
	if memReqMB >= maxMB {
		return maxBoot
	}
	spanMB := int64(maxMB - minMB)
	spanNs := int64(maxBoot - minBoot)
	offset := int64(memReqMB - minMB)
	return minBoot + time.Duration((offset*spanNs)/spanMB)
}

type sandbox struct {
	id          uint64
	gen         uint64 // bumped on reuse/eviction so stale EventTTLExpire is ignored in O(1)
	fnID        uint32
	memMB       uint64
	busy        bool
	busyStartNs int64
	idleSinceNs int64
}

type pendingExec struct {
	req        scheduler.Request
	sb         *sandbox
	coldBootNs int64
	ttlScale   float32
	isCold     bool
}

type workerModel struct {
	id         uint32
	totalRAMMB uint64
	usedRAMMB  uint64
	freeRAMMB  uint64

	cpuSlots  uint32
	busySlots uint32
	waitQueue []pendingExec

	epoch    uint64
	evictSeq uint64

	sandboxes map[uint64]*sandbox
	idleByFn  map[uint32][]*sandbox
	iatByFn   map[uint32]*iatRing

	// Incremental telemetry / accounting integrals.
	lastRAMUpdateNs  int64
	ramUtilAreaSec   float64 // integral of (usedRAMMB / totalRAMMB) dt in seconds
	busyMemMBSeconds float64
	idleMemMBSeconds float64
	requestsAssigned uint64
	forcedEvictions  uint64
	ttlExpirations   uint64
	oomCount         uint64
}

func newWorkerModel(id uint32, totalRAMMB uint64, cpuSlots uint32, startNs int64) workerModel {
	return workerModel{
		id:              id,
		totalRAMMB:      totalRAMMB,
		usedRAMMB:       0,
		freeRAMMB:       totalRAMMB,
		cpuSlots:        cpuSlots,
		sandboxes:       make(map[uint64]*sandbox),
		idleByFn:        make(map[uint32][]*sandbox),
		iatByFn:         make(map[uint32]*iatRing),
		lastRAMUpdateNs: startNs,
	}
}

func (w *workerModel) activeLoad() uint32 {
	return w.busySlots + uint32(len(w.waitQueue))
}

func (w *workerModel) idleCount() int {
	n := 0
	for _, list := range w.idleByFn {
		n += len(list)
	}
	return n
}

// integrateRAM advances the time-weighted RAM utilization integral up to nowNs.
func (w *workerModel) integrateRAM(nowNs int64) {
	if nowNs <= w.lastRAMUpdateNs {
		return
	}
	if w.totalRAMMB > 0 {
		dtSec := float64(nowNs-w.lastRAMUpdateNs) / 1e9
		w.ramUtilAreaSec += (float64(w.usedRAMMB) / float64(w.totalRAMMB)) * dtSec
	}
	w.lastRAMUpdateNs = nowNs
}

func (w *workerModel) assertRAMConservation() {
	if w.usedRAMMB+w.freeRAMMB != w.totalRAMMB {
		panic(fmt.Sprintf(
			"sim: RAM conservation violated on worker %d: used=%d free=%d total=%d",
			w.id, w.usedRAMMB, w.freeRAMMB, w.totalRAMMB,
		))
	}
}

func (w *workerModel) status(nowNs int64) scheduler.WorkerStatus {
	return scheduler.WorkerStatus{
		TotalRAMMB:  w.totalRAMMB,
		FreeRAMMB:   w.freeRAMMB,
		TimestampNs: nowNs,
		EvictSeq:    w.evictSeq,
		WorkerID:    w.id,
		Load:        w.activeLoad(),
	}
}

func (w *workerModel) recordArrivalIAT(fnID uint32, nowNs int64) {
	ring, ok := w.iatByFn[fnID]
	if !ok {
		ring = &iatRing{}
		w.iatByFn[fnID] = ring
	}
	ring.record(nowNs)
}

func (w *workerModel) computeTTL(fnID uint32, ttlScale float32, cfg *Config) time.Duration {
	localTTL := cfg.BaseTTL
	if cfg.AdaptiveTTL {
		if ring, ok := w.iatByFn[fnID]; ok {
			localTTL = ring.p95Duration(cfg.BaseTTL)
		}
	}
	scaleMilli := int64(1000)
	if ttlScale > 0 {
		scaleMilli = int64(math.Round(float64(ttlScale) * 1000))
		if scaleMilli <= 0 {
			scaleMilli = 1
		}
	}
	// Divide/multiply in integer arithmetic to avoid float32 representation drift
	// (e.g., float32(0.4) == 0.40000000596...).
	scaled := time.Duration((int64(localTTL) / 1000) * scaleMilli)
	return clampDuration(scaled, cfg.MinTTL, cfg.MaxTTL)
}

// claimIdle pops the most-recently-used idle sandbox for fnID (LIFO), keeping
// older idle sandboxes eligible for TTL expiration first.
func (w *workerModel) claimIdle(fnID uint32, nowNs int64) *sandbox {
	list := w.idleByFn[fnID]
	if len(list) == 0 {
		return nil
	}
	last := len(list) - 1
	sb := list[last]
	list[last] = nil
	if last == 0 {
		delete(w.idleByFn, fnID)
	} else {
		w.idleByFn[fnID] = list[:last]
	}

	if nowNs > sb.idleSinceNs {
		w.idleMemMBSeconds += float64(sb.memMB) * float64(nowNs-sb.idleSinceNs) / 1e9
	}
	sb.busy = true
	sb.busyStartNs = nowNs
	sb.gen++ // invalidate any pending EventTTLExpire in O(1)
	return sb
}

func (w *workerModel) removeIdleFromFnList(sb *sandbox) {
	list := w.idleByFn[sb.fnID]
	for i, cand := range list {
		if cand.id == sb.id {
			last := len(list) - 1
			copy(list[i:], list[i+1:])
			list[last] = nil
			if last == 0 {
				delete(w.idleByFn, sb.fnID)
			} else {
				w.idleByFn[sb.fnID] = list[:last]
			}
			return
		}
	}
}

// pickEvictionVictim selects one idle sandbox deterministically (immune to Go
// map iteration order) using either EvictLRU or EvictPriority.
func (w *workerModel) pickEvictionVictim(nowNs int64, policy EvictPolicy, coldBootFn func(uint32) time.Duration) *sandbox {
	var victim *sandbox
	var victimScore float64

	for _, sb := range w.sandboxes {
		if sb.busy {
			continue
		}
		if victim == nil {
			victim = sb
			if policy == EvictPriority {
				victimScore = priorityRetentionScore(sb, nowNs, coldBootFn)
			}
			continue
		}

		switch policy {
		case EvictPriority:
			score := priorityRetentionScore(sb, nowNs, coldBootFn)
			if score < victimScore ||
				(score == victimScore && sb.idleSinceNs < victim.idleSinceNs) ||
				(score == victimScore && sb.idleSinceNs == victim.idleSinceNs && sb.id < victim.id) {
				victim = sb
				victimScore = score
			}
		default: // EvictLRU
			if sb.idleSinceNs < victim.idleSinceNs ||
				(sb.idleSinceNs == victim.idleSinceNs && sb.id < victim.id) {
				victim = sb
			}
		}
	}
	return victim
}

// priorityRetentionScore computes a Greedy-Dual / FaasCache-inspired utility
// score: higher cold-boot cost per MB of fresh memory is worth keeping longer;
// lower score is evicted first.
func priorityRetentionScore(sb *sandbox, nowNs int64, coldBootFn func(uint32) time.Duration) float64 {
	bootNs := float64(coldBootFn(uint32(sb.memMB)))
	if bootNs <= 0 {
		bootNs = 1
	}
	idleAgeSec := float64(nowNs-sb.idleSinceNs) / 1e9
	if idleAgeSec < 0 {
		idleAgeSec = 0
	}
	mem := float64(sb.memMB)
	if mem <= 0 {
		mem = 1
	}
	return bootNs / (mem * (1.0 + idleAgeSec))
}

// evictSandbox removes an idle sandbox, frees its RAM, and emits an EVICT via emitEvict.
func (w *workerModel) evictSandbox(sb *sandbox, nowNs int64, forced bool, emitEvict func(scheduler.EvictEvent)) {
	w.integrateRAM(nowNs)
	if nowNs > sb.idleSinceNs {
		w.idleMemMBSeconds += float64(sb.memMB) * float64(nowNs-sb.idleSinceNs) / 1e9
	}
	w.removeIdleFromFnList(sb)
	delete(w.sandboxes, sb.id)

	w.usedRAMMB -= sb.memMB
	w.freeRAMMB += sb.memMB
	w.assertRAMConservation()

	sb.gen++ // invalidate any pending EventTTLExpire
	if forced {
		w.forcedEvictions++
	} else {
		w.ttlExpirations++
	}

	w.evictSeq++
	emitEvict(scheduler.EvictEvent{
		WorkerEpoch: w.epoch,
		EvictSeq:    w.evictSeq,
		WorkerID:    w.id,
		FnID:        sb.fnID,
		MemMB:       uint32(sb.memMB),
		Forced:      forced,
	})
}

// allocateCold ensures FreeRAMMB >= memMB (reclaiming idle sandboxes via
// reactive eviction if needed) and creates a new busy sandbox. Returns nil if
// active sandboxes saturate worker RAM (OOM).
func (w *workerModel) allocateCold(
	sbID uint64,
	fnID uint32,
	memMB uint64,
	nowNs int64,
	cfg *Config,
	emitEvict func(scheduler.EvictEvent),
) *sandbox {
	if memMB > w.totalRAMMB {
		w.oomCount++
		return nil
	}

	// Reactive force-eviction of idle sandboxes if RAM is insufficient.
	for w.freeRAMMB < memMB {
		victim := w.pickEvictionVictim(nowNs, cfg.EvictPolicy, cfg.ColdBootFn)
		if victim == nil {
			// All remaining sandboxes are actively busy; cannot reclaim RAM -> OOM.
			w.oomCount++
			return nil
		}
		w.evictSandbox(victim, nowNs, true, emitEvict)
	}

	w.integrateRAM(nowNs)
	w.usedRAMMB += memMB
	w.freeRAMMB -= memMB
	w.assertRAMConservation()

	sb := &sandbox{
		id:          sbID,
		gen:         1,
		fnID:        fnID,
		memMB:       memMB,
		busy:        true,
		busyStartNs: nowNs,
	}
	w.sandboxes[sb.id] = sb
	return sb
}

// releaseToIdle transitions a completed sandbox from busy to idle and records
// its busy memory-time integral.
func (w *workerModel) releaseToIdle(sb *sandbox, nowNs int64) {
	if nowNs > sb.busyStartNs {
		w.busyMemMBSeconds += float64(sb.memMB) * float64(nowNs-sb.busyStartNs) / 1e9
	}
	sb.busy = false
	sb.idleSinceNs = nowNs
	sb.gen++
	w.idleByFn[sb.fnID] = append(w.idleByFn[sb.fnID], sb)
}

// finalize closes out RAM-utilization and any remaining idle sandbox integrals
// at simulation end time.
func (w *workerModel) finalize(endNs int64) {
	w.integrateRAM(endNs)
	for _, sb := range w.sandboxes {
		if !sb.busy && endNs > sb.idleSinceNs {
			w.idleMemMBSeconds += float64(sb.memMB) * float64(endNs-sb.idleSinceNs) / 1e9
			sb.idleSinceNs = endNs
		}
	}
}
