package sim

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"faastq/pkg/scheduler"
)

// Config parameterizes a deterministic discrete-event simulation run.
type Config struct {
	Workers        uint32                              // Number of homogeneous workers in the cluster (> 0).
	WorkerRAMMB    uint64                              // Fixed memory ceiling per worker in MB (> 0).
	WorkerCPUs     uint32                              // Execution slots C_w per worker (default 4).
	BaseTTL        time.Duration                       // Default idle keep-alive TTL (default 45s).
	MinTTL         time.Duration                       // Minimum effective TTL floor (default 5s).
	MaxTTL         time.Duration                       // Maximum effective TTL ceiling (default 300s).
	AdaptiveTTL    bool                                // If true, scale per-function IAT localTTL(f) by Decision.TTLScale.
	EvictPolicy    EvictPolicy                         // Idle eviction order under RAM pressure (EvictLRU or EvictPriority).
	StatusInterval time.Duration                       // Periodic STATUS heartbeat cadence; 0 disables periodic heartbeats.
	TickInterval   time.Duration                       // Optional periodic callback cadence (e.g., simulated Coach); 0 disables.
	ColdBootFn     func(memReqMB uint32) time.Duration // Cold-boot latency model (default DefaultColdBootDuration).
	Seed           uint64                              // Deterministic PRNG seed for this simulation run.

	// Optional streaming hooks consumed by Issue #4 metrics, Phase 3 Coach, and event logging.
	OnOutcome func(RequestOutcome)
	OnTick    func(nowNs int64)
	OnEvent   func(Event)
}

func (c *Config) normalize() error {
	if c.Workers == 0 {
		return errors.New("sim: Config.Workers must be > 0")
	}
	if c.WorkerRAMMB == 0 {
		return errors.New("sim: Config.WorkerRAMMB must be > 0")
	}
	if c.WorkerCPUs == 0 {
		c.WorkerCPUs = 4
	}
	if c.BaseTTL <= 0 {
		c.BaseTTL = 45 * time.Second
	}
	if c.MinTTL <= 0 {
		c.MinTTL = 5 * time.Second
	}
	if c.MaxTTL <= 0 {
		c.MaxTTL = 300 * time.Second
	}
	if c.MinTTL > c.MaxTTL {
		return fmt.Errorf("sim: Config.MinTTL (%v) exceeds Config.MaxTTL (%v)", c.MinTTL, c.MaxTTL)
	}
	if c.ColdBootFn == nil {
		c.ColdBootFn = DefaultColdBootDuration
	}
	if c.StatusInterval < 0 {
		return errors.New("sim: Config.StatusInterval must be >= 0")
	}
	if c.TickInterval < 0 {
		return errors.New("sim: Config.TickInterval must be >= 0")
	}
	return nil
}

// RequestOutcome captures the end-to-end result of one scheduled arrival.
type RequestOutcome struct {
	ArrivalNs    int64
	CompletionNs int64 // Equal to ArrivalNs when Rejected or OOM.
	ExecDuration time.Duration
	FnID         uint32
	MemReqMB     uint32
	WorkerID     uint32
	ActualWarm   bool
	Rejected     bool
	RejectReason scheduler.RejectReason
	OOM          bool
}

// WorkerSummary reports per-worker aggregate statistics for CV calculations.
type WorkerSummary struct {
	WorkerID          uint32
	RequestsAssigned  uint64
	AvgRAMUtilization float64 // Time-averaged UsedRAM / TotalRAM over [0, SimEndNs].
	ForcedEvictions   uint64
	TTLExpirations    uint64
	OOMs              uint64
}

// RunSummary aggregates deterministic cluster-wide statistics from Engine.Run.
type RunSummary struct {
	TotalArrivals   uint64
	Dispatched      uint64
	Completed       uint64
	WarmHits        uint64
	ColdStarts      uint64
	Rejected        uint64
	OOMs            uint64
	ForcedEvictions uint64
	TTLExpirations  uint64
	WastedMemMBSec  float64 // WMT: idle sandbox memory-time integral (MB*s).
	BusyMemMBSec    float64 // Busy sandbox memory-time integral (MB*s).
	EMCR            float64 // BusyMemMBSec / (BusyMemMBSec + WastedMemMBSec).
	SimStartNs      int64
	SimEndNs        int64
	EventsProcessed uint64
	WorkerSummaries []WorkerSummary
}

// Engine executes a deterministic discrete-event simulation over any
// implementation of scheduler.Scheduler.
type Engine struct {
	cfg     Config
	clock   *VirtualClock
	rng     *rand.Rand
	sched   scheduler.Scheduler
	queue   eventHeap
	workers []workerModel

	nextSeq       uint64
	nextSandboxID uint64

	pendingArrivals uint64
	activeRequests  uint64
	totalArrivals   uint64
	dispatched      uint64
	completed       uint64
	warmHits        uint64
	coldStarts      uint64
	rejected        uint64
	ooms            uint64
	eventsProcessed uint64

	started  bool
	finished bool
}

// NewEngine validates cfg and builds a deterministic Engine driving sched.
func NewEngine(cfg Config, sched scheduler.Scheduler) (*Engine, error) {
	if sched == nil {
		return nil, errors.New("sim: scheduler must not be nil")
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}

	clock := NewVirtualClock(0)
	// Derive deterministic SplitMix-like second seed word from cfg.Seed so
	// PCG never receives degenerate (0, 0) state while remaining 100% seeded.
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))

	workers := make([]workerModel, cfg.Workers)
	for i := uint32(0); i < cfg.Workers; i++ {
		workers[i] = newWorkerModel(i, cfg.WorkerRAMMB, cfg.WorkerCPUs, 0)
	}

	return &Engine{
		cfg:     cfg,
		clock:   clock,
		rng:     rng,
		sched:   sched,
		workers: workers,
	}, nil
}

// Clock returns the engine's read-only virtual Clock interface.
func (e *Engine) Clock() Clock {
	return e.clock
}

// RNG returns the engine's explicit seeded random generator (never global rand).
func (e *Engine) RNG() *rand.Rand {
	return e.rng
}

// ScheduleArrival enqueues an open-loop invocation arrival at req.ArrivalNs.
func (e *Engine) ScheduleArrival(req scheduler.Request) {
	if req.ArrivalNs < 0 {
		panic(fmt.Sprintf("sim: negative arrival timestamp %d", req.ArrivalNs))
	}
	if e.finished {
		panic("sim: Engine.ScheduleArrival cannot be called after Run returns")
	}
	if req.ArrivalNs < e.clock.Now() {
		panic(fmt.Sprintf("sim: arrival timestamp %d precedes current clock %d", req.ArrivalNs, e.clock.Now()))
	}
	e.pendingArrivals++
	e.pushEvent(Event{
		TimeNs:  req.ArrivalNs,
		Kind:    EventArrival,
		Request: req,
		FnID:    req.FnID,
	})
}

func (e *Engine) pushEvent(ev Event) {
	e.nextSeq++
	ev.Seq = e.nextSeq
	e.queue.push(ev)
}

func (e *Engine) hasWorkRemaining() bool {
	if e.pendingArrivals > 0 || e.activeRequests > 0 {
		return true
	}
	for i := range e.workers {
		if e.workers[i].idleCount() > 0 {
			return true
		}
	}
	return false
}

// Run executes all scheduled events until arrivals, active executions, and idle
// sandboxes have drained, returning a deterministic RunSummary.
func (e *Engine) Run() RunSummary {
	if e.started {
		panic("sim: Engine.Run cannot be called more than once on the same Engine instance")
	}
	e.started = true

	// Announce initial worker topology cleanly through the unified Scheduler contract.
	for i := range e.workers {
		e.sched.OnWorkerStatus(e.workers[i].status(0))
	}

	if e.cfg.StatusInterval > 0 && e.hasWorkRemaining() {
		e.pushEvent(Event{
			TimeNs: int64(e.cfg.StatusInterval),
			Kind:   EventStatusHeartbeat,
		})
	}
	if e.cfg.TickInterval > 0 && e.cfg.OnTick != nil && e.hasWorkRemaining() {
		e.pushEvent(Event{
			TimeNs: int64(e.cfg.TickInterval),
			Kind:   EventPeriodicTick,
		})
	}

	for e.queue.len() > 0 {
		ev := e.queue.pop()
		// Cancelled TTL timers (sandbox already reused or evicted) never fired
		// in reality; discard them before advancing the virtual clock so stale
		// timers cannot stretch SimEndNs or dilute AvgRAMUtilization.
		if ev.Kind == EventTTLExpire && e.isStaleTTLExpire(ev) {
			continue
		}
		// Discard trailing monitoring events once all workload state has drained
		// so they do not extend SimEndNs or dilute AvgRAMUtilization.
		if (ev.Kind == EventStatusHeartbeat || ev.Kind == EventPeriodicTick) && !e.hasWorkRemaining() {
			continue
		}
		e.clock.AdvanceTo(ev.TimeNs)
		e.eventsProcessed++
		if e.cfg.OnEvent != nil {
			e.cfg.OnEvent(ev)
		}

		switch ev.Kind {
		case EventArrival:
			e.handleArrival(ev)
		case EventComplete:
			e.handleComplete(ev)
		case EventOffer:
			e.handleOffer(ev)
		case EventTTLExpire:
			e.handleTTLExpire(ev)
		case EventEvict:
			e.handleEvict(ev)
		case EventStatusHeartbeat:
			e.handleStatusHeartbeat(ev)
		case EventPeriodicTick:
			e.handlePeriodicTick(ev)
		default:
			panic(fmt.Sprintf("sim: unknown event kind %d", ev.Kind))
		}
	}

	e.finished = true
	endNs := e.clock.Now()
	return e.buildSummary(endNs)
}

func (e *Engine) handleArrival(ev Event) {
	e.pendingArrivals--
	e.totalArrivals++
	nowNs := e.clock.Now()
	req := ev.Request

	dec := e.sched.OnArrival(req)
	if dec.Rejected {
		e.rejected++
		e.emitOutcome(RequestOutcome{
			ArrivalNs:    req.ArrivalNs,
			CompletionNs: nowNs,
			ExecDuration: req.ExecDuration,
			FnID:         req.FnID,
			MemReqMB:     req.MemReqMB,
			Rejected:     true,
			RejectReason: dec.Reason,
		})
		return
	}

	if int(dec.WorkerID) >= len(e.workers) {
		panic(fmt.Sprintf("sim: scheduler returned out-of-range WorkerID %d (workers=%d)", dec.WorkerID, len(e.workers)))
	}

	e.dispatched++
	w := &e.workers[dec.WorkerID]
	w.recordArrivalIAT(req.FnID, nowNs)

	// Resolve warm idle sandbox or cold allocation (with reactive eviction / OOM).
	sb := w.claimIdle(req.FnID, nowNs)
	isCold := false
	var coldBootNs int64
	if sb == nil {
		isCold = true
		e.nextSandboxID++
		sb = w.allocateCold(e.nextSandboxID, req.FnID, uint64(req.MemReqMB), nowNs, &e.cfg, e.scheduleEvict)
		if sb == nil {
			// Worker OOM: active sandboxes leave insufficient RAM. Reconcile
			// the worker's actual status immediately so predicted Load and
			// FreeRAMMB do not retain phantom drift for the dropped dispatch
			// (do not synthesize an OFFER since no idle sandbox was created).
			e.ooms++
			e.sched.OnWorkerStatus(w.status(nowNs))
			e.emitOutcome(RequestOutcome{
				ArrivalNs:    req.ArrivalNs,
				CompletionNs: nowNs,
				ExecDuration: req.ExecDuration,
				FnID:         req.FnID,
				MemReqMB:     req.MemReqMB,
				WorkerID:     w.id,
				OOM:          true,
			})
			return
		}
		coldBootNs = int64(e.cfg.ColdBootFn(req.MemReqMB))
		e.coldStarts++
	} else {
		e.warmHits++
	}

	w.requestsAssigned++
	e.activeRequests++

	// G/G/C_w execution slot acquisition.
	if w.busySlots < w.cpuSlots {
		w.busySlots++
		e.pushEvent(Event{
			TimeNs:     nowNs + coldBootNs + int64(req.ExecDuration),
			Kind:       EventComplete,
			WorkerID:   w.id,
			FnID:       req.FnID,
			SandboxID:  sb.id,
			SandboxGen: sb.gen,
			Request:    req,
			TTLScale:   dec.TTLScale,
			IsCold:     isCold,
		})
	} else {
		w.waitQueue = append(w.waitQueue, pendingExec{
			req:        req,
			sb:         sb,
			coldBootNs: coldBootNs,
			ttlScale:   dec.TTLScale,
			isCold:     isCold,
		})
	}
}

func (e *Engine) handleComplete(ev Event) {
	nowNs := e.clock.Now()
	w := &e.workers[ev.WorkerID]

	w.busySlots--
	e.activeRequests--
	e.completed++

	e.emitOutcome(RequestOutcome{
		ArrivalNs:    ev.Request.ArrivalNs,
		CompletionNs: nowNs,
		ExecDuration: ev.Request.ExecDuration,
		FnID:         ev.Request.FnID,
		MemReqMB:     ev.Request.MemReqMB,
		WorkerID:     w.id,
		ActualWarm:   !ev.IsCold,
	})

	sb, ok := w.sandboxes[ev.SandboxID]
	if !ok {
		panic(fmt.Sprintf("sim: completed sandbox %d missing on worker %d", ev.SandboxID, w.id))
	}

	// Transition sandbox busy -> idle, schedule TTL expiry, and emit async OFFER event.
	w.releaseToIdle(sb, nowNs)
	ttl := w.computeTTL(sb.fnID, ev.TTLScale, &e.cfg)
	e.pushEvent(Event{
		TimeNs:     nowNs + int64(ttl),
		Kind:       EventTTLExpire,
		WorkerID:   w.id,
		FnID:       sb.fnID,
		SandboxID:  sb.id,
		SandboxGen: sb.gen,
	})
	e.pushEvent(Event{
		TimeNs:      nowNs,
		Kind:        EventOffer,
		WorkerID:    w.id,
		FnID:        sb.fnID,
		WorkerEpoch: w.epoch,
	})

	// If requests are waiting in the worker's FIFO queue, dispatch the next onto the freed CPU slot.
	if len(w.waitQueue) > 0 {
		next := w.waitQueue[0]
		copy(w.waitQueue, w.waitQueue[1:])
		w.waitQueue[len(w.waitQueue)-1] = pendingExec{}
		w.waitQueue = w.waitQueue[:len(w.waitQueue)-1]

		w.busySlots++
		e.pushEvent(Event{
			TimeNs:     nowNs + next.coldBootNs + int64(next.req.ExecDuration),
			Kind:       EventComplete,
			WorkerID:   w.id,
			FnID:       next.req.FnID,
			SandboxID:  next.sb.id,
			SandboxGen: next.sb.gen,
			Request:    next.req,
			TTLScale:   next.ttlScale,
			IsCold:     next.isCold,
		})
	}
}

func (e *Engine) scheduleEvict(ev scheduler.EvictEvent) {
	e.pushEvent(Event{
		TimeNs:      e.clock.Now(),
		Kind:        EventEvict,
		WorkerID:    ev.WorkerID,
		FnID:        ev.FnID,
		MemMB:       ev.MemMB,
		WorkerEpoch: ev.WorkerEpoch,
		EvictSeq:    ev.EvictSeq,
		Forced:      ev.Forced,
	})
}

func (e *Engine) handleOffer(ev Event) {
	e.sched.OnWorkerOffer(scheduler.OfferEvent{
		WorkerEpoch: ev.WorkerEpoch,
		TimestampNs: ev.TimeNs,
		WorkerID:    ev.WorkerID,
		FnID:        ev.FnID,
	})
}

func (e *Engine) handleEvict(ev Event) {
	e.sched.OnWorkerEvict(scheduler.EvictEvent{
		WorkerEpoch: ev.WorkerEpoch,
		EvictSeq:    ev.EvictSeq,
		WorkerID:    ev.WorkerID,
		FnID:        ev.FnID,
		MemMB:       ev.MemMB,
		Forced:      ev.Forced,
	})
}

func (e *Engine) isStaleTTLExpire(ev Event) bool {
	w := &e.workers[ev.WorkerID]
	sb, ok := w.sandboxes[ev.SandboxID]
	return !ok || sb.busy || sb.gen != ev.SandboxGen
}

func (e *Engine) handleTTLExpire(ev Event) {
	w := &e.workers[ev.WorkerID]
	sb, ok := w.sandboxes[ev.SandboxID]
	if !ok || sb.busy || sb.gen != ev.SandboxGen {
		return
	}
	w.evictSandbox(sb, e.clock.Now(), false, e.scheduleEvict)
}

func (e *Engine) handleStatusHeartbeat(_ Event) {
	nowNs := e.clock.Now()
	for i := range e.workers {
		e.sched.OnWorkerStatus(e.workers[i].status(nowNs))
	}
	if e.hasWorkRemaining() {
		e.pushEvent(Event{
			TimeNs: nowNs + int64(e.cfg.StatusInterval),
			Kind:   EventStatusHeartbeat,
		})
	}
}

func (e *Engine) handlePeriodicTick(_ Event) {
	nowNs := e.clock.Now()
	if e.cfg.OnTick != nil {
		e.cfg.OnTick(nowNs)
	}
	if e.hasWorkRemaining() {
		e.pushEvent(Event{
			TimeNs: nowNs + int64(e.cfg.TickInterval),
			Kind:   EventPeriodicTick,
		})
	}
}

func (e *Engine) emitOutcome(out RequestOutcome) {
	if e.cfg.OnOutcome != nil {
		e.cfg.OnOutcome(out)
	}
}

func (e *Engine) buildSummary(endNs int64) RunSummary {
	summary := RunSummary{
		TotalArrivals:   e.totalArrivals,
		Dispatched:      e.dispatched,
		Completed:       e.completed,
		WarmHits:        e.warmHits,
		ColdStarts:      e.coldStarts,
		Rejected:        e.rejected,
		OOMs:            e.ooms,
		SimStartNs:      0,
		SimEndNs:        endNs,
		EventsProcessed: e.eventsProcessed,
		WorkerSummaries: make([]WorkerSummary, len(e.workers)),
	}

	horizonSec := float64(endNs) / 1e9
	for i := range e.workers {
		w := &e.workers[i]
		w.finalize(endNs)
		w.assertRAMConservation()

		avgUtil := 0.0
		if horizonSec > 0 {
			avgUtil = w.ramUtilAreaSec / horizonSec
		}
		summary.ForcedEvictions += w.forcedEvictions
		summary.TTLExpirations += w.ttlExpirations
		summary.WastedMemMBSec += w.idleMemMBSeconds
		summary.BusyMemMBSec += w.busyMemMBSeconds

		summary.WorkerSummaries[i] = WorkerSummary{
			WorkerID:          w.id,
			RequestsAssigned:  w.requestsAssigned,
			AvgRAMUtilization: avgUtil,
			ForcedEvictions:   w.forcedEvictions,
			TTLExpirations:    w.ttlExpirations,
			OOMs:              w.oomCount,
		}
	}

	totalMemTime := summary.BusyMemMBSec + summary.WastedMemMBSec
	if totalMemTime > 0 {
		summary.EMCR = summary.BusyMemMBSec / totalMemTime
	}
	return summary
}
