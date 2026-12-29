package sim

import (
	"go/ast"
	"go/parser"
	"go/token"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"faastq/pkg/scheduler"
)

// mockScheduler is a simple deterministic scheduler used to drive Engine
// through cold starts, warm reuse, TTL evictions, rejections, and OOM paths.
type mockScheduler struct {
	targetWorker uint32
	ttlScale     float32
	guardRAM     bool

	workers map[uint32]scheduler.WorkerStatus
	warm    map[uint32][]uint32 // fnID -> workers with idle offers
	offers  []scheduler.OfferEvent
	evicts  []scheduler.EvictEvent
	status  []scheduler.WorkerStatus
}

var _ scheduler.Scheduler = (*mockScheduler)(nil)

func newMockScheduler(targetWorker uint32, ttlScale float32, guardRAM bool) *mockScheduler {
	return &mockScheduler{
		targetWorker: targetWorker,
		ttlScale:     ttlScale,
		guardRAM:     guardRAM,
		workers:      make(map[uint32]scheduler.WorkerStatus),
		warm:         make(map[uint32][]uint32),
	}
}

func (m *mockScheduler) OnArrival(req scheduler.Request) scheduler.Decision {
	if list := m.warm[req.FnID]; len(list) > 0 {
		wID := list[len(list)-1]
		m.warm[req.FnID] = list[:len(list)-1]
		return scheduler.Decision{
			WorkerID: wID,
			TTLScale: m.ttlScale,
			IsWarm:   true,
		}
	}
	wID := m.targetWorker
	if m.guardRAM {
		st, ok := m.workers[wID]
		if !ok || st.FreeRAMMB < uint64(req.MemReqMB) {
			return scheduler.Decision{
				Rejected: true,
				Reason:   scheduler.RejectInsufficientRAM,
			}
		}
		st.FreeRAMMB -= uint64(req.MemReqMB)
		m.workers[wID] = st
	}
	return scheduler.Decision{
		WorkerID: wID,
		TTLScale: m.ttlScale,
		IsWarm:   false,
	}
}

func (m *mockScheduler) OnWorkerOffer(ev scheduler.OfferEvent) {
	m.offers = append(m.offers, ev)
	m.warm[ev.FnID] = append(m.warm[ev.FnID], ev.WorkerID)
}

func (m *mockScheduler) OnWorkerEvict(ev scheduler.EvictEvent) {
	m.evicts = append(m.evicts, ev)
	list := m.warm[ev.FnID]
	for i, wID := range list {
		if wID == ev.WorkerID {
			m.warm[ev.FnID] = append(list[:i], list[i+1:]...)
			break
		}
	}
}

func (m *mockScheduler) OnWorkerStatus(st scheduler.WorkerStatus) {
	m.status = append(m.status, st)
	m.workers[st.WorkerID] = st
}

// TestNoWallClockOrGlobalRNG statically inspects every non-test Go file in
// pkg/sim/ to guarantee zero calls to time.Now/Since/Until or global RNG.
func TestNoWallClockOrGlobalRNG(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	fset := token.NewFileSet()
	forbiddenTime := map[string]bool{"Now": true, "Since": true, "Until": true}
	forbiddenGlobalRand := map[string]bool{
		"Int": true, "IntN": true, "Int32": true, "Int32N": true,
		"Int64": true, "Int64N": true, "Uint": true, "UintN": true,
		"Uint32": true, "Uint32N": true, "Uint64": true, "Uint64N": true,
		"Float32": true, "Float64": true, "NormFloat64": true,
		"ExpFloat64": true, "Perm": true, "Shuffle": true, "N": true,
	}

	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		checked++
		file, err := parser.ParseFile(fset, filepath.Join(".", name), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			if strings.Trim(imp.Path.Value, `"`) == "math/rand" {
				t.Errorf("%s imports legacy math/rand; use seeded math/rand/v2", name)
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			if ident.Name == "time" && forbiddenTime[sel.Sel.Name] {
				t.Errorf("%s:%d calls forbidden wall-clock time.%s", name, fset.Position(call.Pos()).Line, sel.Sel.Name)
			}
			if ident.Name == "rand" && forbiddenGlobalRand[sel.Sel.Name] {
				t.Errorf("%s:%d calls forbidden global rand.%s", name, fset.Position(call.Pos()).Line, sel.Sel.Name)
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("expected to inspect at least one non-test Go file in pkg/sim")
	}
}

func TestVirtualClockMonotonic(t *testing.T) {
	clk := NewVirtualClock(100)
	if clk.Now() != 100 {
		t.Fatalf("Now() = %d, want 100", clk.Now())
	}
	clk.AdvanceTo(250)
	if clk.Now() != 250 {
		t.Fatalf("Now() = %d, want 250", clk.Now())
	}
	clk.AdvanceTo(250) // equal timestamp is allowed

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic when advancing VirtualClock backwards")
		}
	}()
	clk.AdvanceTo(249)
}

func TestEventHeapOrdering(t *testing.T) {
	var h eventHeap
	h.push(Event{TimeNs: 300, Seq: 1})
	h.push(Event{TimeNs: 100, Seq: 3})
	h.push(Event{TimeNs: 100, Seq: 2})
	h.push(Event{TimeNs: 200, Seq: 4})
	h.push(Event{TimeNs: 100, Seq: 1})

	want := [][2]int64{{100, 1}, {100, 2}, {100, 3}, {200, 4}, {300, 1}}
	for i, w := range want {
		got := h.pop()
		if got.TimeNs != w[0] || int64(got.Seq) != w[1] {
			t.Fatalf("pop[%d] = (%d, %d), want (%d, %d)", i, got.TimeNs, got.Seq, w[0], w[1])
		}
	}
}

func TestColdWarmTTLLifecycleEndToEnd(t *testing.T) {
	sched := newMockScheduler(0, 1.0, false)
	var outcomes []RequestOutcome

	eng, err := NewEngine(Config{
		Workers:        1,
		WorkerRAMMB:    1024,
		WorkerCPUs:     4,
		BaseTTL:        10 * time.Second,
		MinTTL:         1 * time.Second,
		MaxTTL:         60 * time.Second,
		StatusInterval: 5 * time.Second,
		ColdBootFn:     func(uint32) time.Duration { return 200 * time.Millisecond },
		Seed:           42,
		OnOutcome:      func(o RequestOutcome) { outcomes = append(outcomes, o) },
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// 1) t=0s: cold start (finishes at 300ms, TTL expires at 10.3s)
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: 100 * time.Millisecond, FnID: 7, MemReqMB: 256})
	// 2) t=5s: warm reuse (cancels 10.3s TTL, finishes at 5.1s, new TTL expires at 15.1s)
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: int64(5 * time.Second), ExecDuration: 100 * time.Millisecond, FnID: 7, MemReqMB: 256})
	// 3) t=20s: after 15.1s TTL expiry -> must be a cold start again
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: int64(20 * time.Second), ExecDuration: 100 * time.Millisecond, FnID: 7, MemReqMB: 256})

	sum := eng.Run()

	if sum.TotalArrivals != 3 || sum.Completed != 3 || sum.ColdStarts != 2 || sum.WarmHits != 1 {
		t.Fatalf("unexpected counts: %+v", sum)
	}
	if sum.TTLExpirations != 2 || sum.ForcedEvictions != 0 || sum.OOMs != 0 {
		t.Fatalf("unexpected eviction/OOM counts: %+v", sum)
	}
	if len(sched.offers) != 3 {
		t.Fatalf("expected 3 OFFER events, got %d", len(sched.offers))
	}
	if len(sched.evicts) != 2 || sched.evicts[0].Forced || sched.evicts[1].Forced {
		t.Fatalf("expected 2 non-forced TTL EVICT events, got %+v", sched.evicts)
	}
	if len(outcomes) != 3 {
		t.Fatalf("expected 3 outcomes, got %d", len(outcomes))
	}
	if outcomes[0].ActualWarm || outcomes[0].CompletionNs != int64(300*time.Millisecond) {
		t.Fatalf("outcome[0] = %+v, want cold completion at 300ms", outcomes[0])
	}
	if !outcomes[1].ActualWarm || outcomes[1].CompletionNs != int64(5100*time.Millisecond) {
		t.Fatalf("outcome[1] = %+v, want warm completion at 5.1s", outcomes[1])
	}
	if outcomes[2].ActualWarm || outcomes[2].CompletionNs != int64(20300*time.Millisecond) {
		t.Fatalf("outcome[2] = %+v, want cold completion at 20.3s", outcomes[2])
	}
	if eng.workers[0].usedRAMMB != 0 || eng.workers[0].freeRAMMB != 1024 {
		t.Fatalf("expected all RAM freed after drain, got used=%d free=%d", eng.workers[0].usedRAMMB, eng.workers[0].freeRAMMB)
	}
	if sum.EMCR <= 0 || sum.EMCR >= 1 || sum.WastedMemMBSec <= 0 {
		t.Fatalf("expected positive WMT and 0 < EMCR < 1, got WMT=%f EMCR=%f", sum.WastedMemMBSec, sum.EMCR)
	}
}

func TestTTLScaleAndAdaptiveIAT(t *testing.T) {
	// Verify Decision.TTLScale scales BaseTTL directly (0.4 * 40s = 16s).
	runWithScale := func(scale float32) int64 {
		sched := newMockScheduler(0, scale, false)
		eng, err := NewEngine(Config{
			Workers:     1,
			WorkerRAMMB: 1024,
			BaseTTL:     40 * time.Second,
			MinTTL:      5 * time.Second,
			MaxTTL:      300 * time.Second,
			AdaptiveTTL: false,
			ColdBootFn:  func(uint32) time.Duration { return 0 },
			Seed:        1,
		}, sched)
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 1, MemReqMB: 128})
		sum := eng.Run()
		return sum.SimEndNs
	}

	tightEnd := runWithScale(0.4) // 1s exec + 16s TTL = 17s
	warmEnd := runWithScale(1.5)  // 1s exec + 60s TTL = 61s
	if tightEnd != int64(17*time.Second) {
		t.Fatalf("TTLScale=0.4 SimEndNs = %v, want 17s", time.Duration(tightEnd))
	}
	if warmEnd != int64(61*time.Second) {
		t.Fatalf("TTLScale=1.5 SimEndNs = %v, want 61s", time.Duration(warmEnd))
	}

	// Verify AdaptiveTTL learns short 8s IAT instead of using BaseTTL=45s, then multiplies by TTLScale=1.5 -> 12s.
	sched := newMockScheduler(0, 1.5, false)
	eng, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 1024,
		BaseTTL:     45 * time.Second,
		MinTTL:      5 * time.Second,
		MaxTTL:      300 * time.Second,
		AdaptiveTTL: true,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        2,
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	// 3 arrivals at 0s, 8s, 16s -> two IAT samples of 8s -> p95 = 8s -> scaled by 1.5 = 12s.
	// Third request finishes at 17s, expires at 17s + 12s = 29s.
	for i := 0; i < 3; i++ {
		eng.ScheduleArrival(scheduler.Request{
			ArrivalNs:    int64(time.Duration(i*8) * time.Second),
			ExecDuration: time.Second,
			FnID:         3,
			MemReqMB:     128,
		})
	}
	sum := eng.Run()
	if sum.SimEndNs != int64(29*time.Second) {
		t.Fatalf("AdaptiveTTL SimEndNs = %v, want 29s", time.Duration(sum.SimEndNs))
	}
}

func TestGGCwCPUQueueingDelay(t *testing.T) {
	sched := newMockScheduler(0, 1.0, false)
	var outcomes []RequestOutcome

	eng, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 4096,
		WorkerCPUs:  2, // C_w = 2 slots
		BaseTTL:     10 * time.Second,
		ColdBootFn:  func(uint32) time.Duration { return 100 * time.Millisecond },
		Seed:        7,
		OnOutcome:   func(o RequestOutcome) { outcomes = append(outcomes, o) },
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// 4 simultaneous cold arrivals at t=0, each 100ms cold + 200ms exec = 300ms service time.
	// First 2 finish at 300ms; next 2 wait in FIFO queue and finish at 600ms.
	for i := uint32(1); i <= 4; i++ {
		eng.ScheduleArrival(scheduler.Request{
			ArrivalNs:    0,
			ExecDuration: 200 * time.Millisecond,
			FnID:         i,
			MemReqMB:     256,
		})
	}

	sum := eng.Run()
	if sum.Completed != 4 || sum.OOMs != 0 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	want := []time.Duration{
		300 * time.Millisecond,
		300 * time.Millisecond,
		600 * time.Millisecond,
		600 * time.Millisecond,
	}
	for i, w := range want {
		if time.Duration(outcomes[i].CompletionNs) != w {
			t.Fatalf("outcome[%d] CompletionNs = %v, want %v", i, time.Duration(outcomes[i].CompletionNs), w)
		}
	}
}

func TestReactiveEvictionOOMAndGuardrail(t *testing.T) {
	// 1) Reactive forced eviction when idle sandboxes can free enough RAM.
	schedEvict := newMockScheduler(0, 1.0, false)
	engEvict, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 1024,
		WorkerCPUs:  4,
		BaseTTL:     60 * time.Second,
		ColdBootFn:  func(uint32) time.Duration { return 50 * time.Millisecond },
		Seed:        10,
	}, schedEvict)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	// fn1 uses 512MB at t=0 (idle at 100ms); fn2 uses 512MB at t=0 (idle at 100ms);
	// fn3 arrives at t=1s needing 1024MB -> must force-evict both idle sandboxes!
	engEvict.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: 50 * time.Millisecond, FnID: 1, MemReqMB: 512})
	engEvict.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: 50 * time.Millisecond, FnID: 2, MemReqMB: 512})
	engEvict.ScheduleArrival(scheduler.Request{ArrivalNs: int64(time.Second), ExecDuration: 50 * time.Millisecond, FnID: 3, MemReqMB: 1024})
	sumEvict := engEvict.Run()
	if sumEvict.ForcedEvictions != 2 || sumEvict.OOMs != 0 || sumEvict.Completed != 3 {
		t.Fatalf("reactive eviction summary = %+v, want ForcedEvictions=2 OOMs=0 Completed=3", sumEvict)
	}

	// 2) OOM when active (busy) sandboxes saturate worker RAM on a RAM-blind baseline.
	schedOOM := newMockScheduler(0, 1.0, false)
	var oomOutcomes []RequestOutcome
	engOOM, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 1024,
		WorkerCPUs:  4,
		BaseTTL:     10 * time.Second,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        11,
		OnOutcome:   func(o RequestOutcome) { oomOutcomes = append(oomOutcomes, o) },
	}, schedOOM)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	// Two 512MB busy requests fill 1024MB; third concurrent 512MB triggers OOM.
	engOOM.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 1, MemReqMB: 512})
	engOOM.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 2, MemReqMB: 512})
	engOOM.ScheduleArrival(scheduler.Request{ArrivalNs: int64(100 * time.Millisecond), ExecDuration: time.Second, FnID: 3, MemReqMB: 512})
	sumOOM := engOOM.Run()
	if sumOOM.OOMs != 1 || sumOOM.Completed != 2 || sumOOM.Rejected != 0 {
		t.Fatalf("OOM summary = %+v, want OOMs=1 Completed=2 Rejected=0", sumOOM)
	}
	if !oomOutcomes[0].OOM {
		t.Fatalf("expected first outcome (t=100ms OOM) to have OOM=true, got %+v", oomOutcomes[0])
	}
	// Verify the OOM path reconciled the worker's actual status immediately
	// (Load=2 active requests, FreeRAMMB=0, t=100ms) without synthesizing an OFFER.
	if len(schedOOM.status) < 2 {
		t.Fatalf("expected OOM status reconciliation, got %d status reports", len(schedOOM.status))
	}
	oomSt := schedOOM.status[1]
	if oomSt.TimestampNs != int64(100*time.Millisecond) || oomSt.Load != 2 || oomSt.FreeRAMMB != 0 {
		t.Fatalf("unexpected OOM reconciled status: %+v", oomSt)
	}
	if len(schedOOM.offers) != 2 {
		t.Fatalf("expected only 2 OFFERs (from the 2 completed requests, none from OOM), got %d", len(schedOOM.offers))
	}

	// 3) Guardrail-enabled scheduler rejects before dispatch -> 0 OOMs.
	schedGuard := newMockScheduler(0, 1.0, true)
	engGuard, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 1024,
		WorkerCPUs:  4,
		BaseTTL:     10 * time.Second,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        12,
	}, schedGuard)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	engGuard.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 1, MemReqMB: 512})
	engGuard.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 2, MemReqMB: 512})
	engGuard.ScheduleArrival(scheduler.Request{ArrivalNs: int64(100 * time.Millisecond), ExecDuration: time.Second, FnID: 3, MemReqMB: 512})
	sumGuard := engGuard.Run()
	if sumGuard.OOMs != 0 || sumGuard.Rejected != 1 || sumGuard.Completed != 2 {
		t.Fatalf("guardrail summary = %+v, want OOMs=0 Rejected=1 Completed=2", sumGuard)
	}
}

func TestEvictLRUVsEvictPriority(t *testing.T) {
	// Worker has 2048 MB:
	// - fn1 (128 MB) becomes idle at t=1s (oldest idle, tiny RAM, high boot/MB)
	// - fn2 (1024 MB) becomes idle at t=2s (newer idle, large RAM, lower boot/MB)
	// At t=3s, fn3 (1024 MB) arrives -> needs to free 128 MB (since free=896 MB).
	// EvictLRU must evict fn1 (older); EvictPriority must evict fn2 (lower boot/(mem*(1+age))).
	runPolicy := func(policy EvictPolicy) uint32 {
		sched := newMockScheduler(0, 1.0, false)
		eng, err := NewEngine(Config{
			Workers:     1,
			WorkerRAMMB: 2048,
			WorkerCPUs:  4,
			BaseTTL:     60 * time.Second,
			EvictPolicy: policy,
			ColdBootFn:  DefaultColdBootDuration,
			Seed:        99,
		}, sched)
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second - DefaultColdBootDuration(128), FnID: 1, MemReqMB: 128})
		eng.ScheduleArrival(scheduler.Request{ArrivalNs: int64(time.Second), ExecDuration: time.Second - DefaultColdBootDuration(1024), FnID: 2, MemReqMB: 1024})
		eng.ScheduleArrival(scheduler.Request{ArrivalNs: int64(3 * time.Second), ExecDuration: 100 * time.Millisecond, FnID: 3, MemReqMB: 1024})
		eng.Run()
		for _, ev := range sched.evicts {
			if ev.Forced {
				return ev.FnID
			}
		}
		t.Fatalf("no forced eviction recorded for policy %d", policy)
		return 0
	}

	if got := runPolicy(EvictLRU); got != 1 {
		t.Fatalf("EvictLRU evicted fn %d, want fn 1 (oldest idle)", got)
	}
	if got := runPolicy(EvictPriority); got != 2 {
		t.Fatalf("EvictPriority evicted fn %d, want fn 2 (lowest boot-per-MB utility)", got)
	}
}

// roundRobinScheduler exercises multi-worker routing deterministically.
type roundRobinScheduler struct {
	workers uint32
	next    uint32
	warm    map[uint32][]uint32
}

func (r *roundRobinScheduler) OnArrival(req scheduler.Request) scheduler.Decision {
	if list := r.warm[req.FnID]; len(list) > 0 {
		w := list[len(list)-1]
		r.warm[req.FnID] = list[:len(list)-1]
		return scheduler.Decision{WorkerID: w, TTLScale: 1.0, IsWarm: true}
	}
	w := r.next % r.workers
	r.next++
	return scheduler.Decision{WorkerID: w, TTLScale: 1.0}
}
func (r *roundRobinScheduler) OnWorkerOffer(ev scheduler.OfferEvent) {
	r.warm[ev.FnID] = append(r.warm[ev.FnID], ev.WorkerID)
}
func (r *roundRobinScheduler) OnWorkerEvict(ev scheduler.EvictEvent) {
	list := r.warm[ev.FnID]
	for i, w := range list {
		if w == ev.WorkerID {
			r.warm[ev.FnID] = append(list[:i], list[i+1:]...)
			break
		}
	}
}
func (r *roundRobinScheduler) OnWorkerStatus(_ scheduler.WorkerStatus) {}

func TestDeterminismBitForBit(t *testing.T) {
	runOnce := func(seed uint64) (RunSummary, []RequestOutcome, []Event, int) {
		sched := &roundRobinScheduler{workers: 5, warm: make(map[uint32][]uint32)}
		var outcomes []RequestOutcome
		var events []Event
		ticks := 0

		eng, err := NewEngine(Config{
			Workers:        5,
			WorkerRAMMB:    2048,
			WorkerCPUs:     4,
			BaseTTL:        20 * time.Second,
			MinTTL:         5 * time.Second,
			MaxTTL:         120 * time.Second,
			AdaptiveTTL:    true,
			EvictPolicy:    EvictPriority,
			StatusInterval: 5 * time.Second,
			TickInterval:   15 * time.Second,
			Seed:           seed,
			OnOutcome:      func(o RequestOutcome) { outcomes = append(outcomes, o) },
			OnTick:         func(int64) { ticks++ },
			OnEvent:        func(ev Event) { events = append(events, ev) },
		}, sched)
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}

		// Generate identical deterministic workload with seeded math/rand/v2.
		gen := rand.New(rand.NewPCG(seed, seed^0xabcdef))
		tiers := []uint32{128, 256, 512, 1024}
		var now int64
		for i := 0; i < 300; i++ {
			now += int64(gen.IntN(250)+10) * int64(time.Millisecond)
			fnID := uint32(gen.IntN(18))
			eng.ScheduleArrival(scheduler.Request{
				ArrivalNs:    now,
				ExecDuration: time.Duration(gen.IntN(400)+20) * time.Millisecond,
				FnID:         fnID,
				MemReqMB:     tiers[fnID%uint32(len(tiers))],
			})
		}

		return eng.Run(), outcomes, events, ticks
	}

	sum1, out1, ev1, ticks1 := runOnce(2026)
	sum2, out2, ev2, ticks2 := runOnce(2026)

	if !reflect.DeepEqual(sum1, sum2) {
		t.Fatalf("RunSummary diverged across identical seeds:\nrun1=%+v\nrun2=%+v", sum1, sum2)
	}
	if !reflect.DeepEqual(out1, out2) {
		t.Fatalf("RequestOutcomes diverged across identical seeds (len1=%d len2=%d)", len(out1), len(out2))
	}
	if !reflect.DeepEqual(ev1, ev2) {
		t.Fatalf("Event logs diverged across identical seeds (len1=%d len2=%d)", len(ev1), len(ev2))
	}
	if ticks1 != ticks2 || ticks1 == 0 {
		t.Fatalf("periodic ticks diverged or zero: ticks1=%d ticks2=%d", ticks1, ticks2)
	}
	if sum1.TotalArrivals != 300 {
		t.Fatalf("TotalArrivals = %d, want 300", sum1.TotalArrivals)
	}
}

func TestConfigValidation(t *testing.T) {
	sched := newMockScheduler(0, 1.0, false)

	if _, err := NewEngine(Config{Workers: 1, WorkerRAMMB: 1024}, nil); err == nil {
		t.Fatal("expected error for nil scheduler")
	}
	if _, err := NewEngine(Config{Workers: 0, WorkerRAMMB: 1024}, sched); err == nil {
		t.Fatal("expected error for 0 workers")
	}
	if _, err := NewEngine(Config{Workers: 1, WorkerRAMMB: 0}, sched); err == nil {
		t.Fatal("expected error for 0 WorkerRAMMB")
	}
	if _, err := NewEngine(Config{Workers: 1, WorkerRAMMB: 1024, MinTTL: 30 * time.Second, MaxTTL: 10 * time.Second}, sched); err == nil {
		t.Fatal("expected error for MinTTL > MaxTTL")
	}
}

func TestMonitoringEventsDiscardedAfterDrain(t *testing.T) {
	sched := newMockScheduler(0, 1.0, false)
	ticks := 0
	eng, err := NewEngine(Config{
		Workers:        1,
		WorkerRAMMB:    1024,
		BaseTTL:        10 * time.Second,
		StatusInterval: 60 * time.Second,
		TickInterval:   60 * time.Second,
		ColdBootFn:     func(uint32) time.Duration { return 0 },
		Seed:           5,
		OnTick:         func(int64) { ticks++ },
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// Finishes at 1s, TTL expires at 11s. Trailing 60s heartbeat/tick must be discarded.
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 1, MemReqMB: 256})
	sum := eng.Run()

	if sum.SimEndNs != int64(11*time.Second) {
		t.Fatalf("SimEndNs = %v, want 11s (monitoring events must not stretch horizon)", time.Duration(sum.SimEndNs))
	}
	if ticks != 0 {
		t.Fatalf("ticks = %d, want 0 (60s tick must not fire after 11s drain)", ticks)
	}
}

func TestScheduleArrivalGuards(t *testing.T) {
	// 1) Dynamic future arrival scheduled from a callback during Run must succeed.
	sched := newMockScheduler(0, 1.0, false)
	var eng *Engine
	var err error
	dynamicScheduled := false
	eng, err = NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 1024,
		BaseTTL:     10 * time.Second,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        1,
		OnOutcome: func(o RequestOutcome) {
			if !dynamicScheduled && o.FnID == 1 {
				dynamicScheduled = true
				eng.ScheduleArrival(scheduler.Request{
					ArrivalNs:    o.CompletionNs + int64(time.Second),
					ExecDuration: time.Second,
					FnID:         2,
					MemReqMB:     128,
				})
			}
		},
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 1, MemReqMB: 128})
	sum := eng.Run()
	if sum.TotalArrivals != 2 || sum.Completed != 2 {
		t.Fatalf("expected dynamic mid-Run arrival to complete, got %+v", sum)
	}

	// 2) Calling ScheduleArrival after Run returns must panic.
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic calling ScheduleArrival after Run returns")
			}
		}()
		eng.ScheduleArrival(scheduler.Request{ArrivalNs: sum.SimEndNs + 1, ExecDuration: time.Second, FnID: 3, MemReqMB: 128})
	}()

	// 3) Calling ScheduleArrival with ArrivalNs < clock.Now() during Run must panic.
	sched2 := newMockScheduler(0, 1.0, false)
	var eng2 *Engine
	eng2, err = NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 1024,
		BaseTTL:     10 * time.Second,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        2,
		OnOutcome: func(o RequestOutcome) {
			if o.FnID == 1 {
				// Current clock is 2s; scheduling at 1s must panic.
				eng2.ScheduleArrival(scheduler.Request{
					ArrivalNs:    int64(time.Second),
					ExecDuration: time.Second,
					FnID:         2,
					MemReqMB:     128,
				})
			}
		},
	}, sched2)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	eng2.ScheduleArrival(scheduler.Request{ArrivalNs: int64(time.Second), ExecDuration: time.Second, FnID: 1, MemReqMB: 128})
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic when scheduling ArrivalNs < clock.Now() during Run")
			}
		}()
		eng2.Run()
	}()
}

func TestRemoveIdlePreservesLIFOOrder(t *testing.T) {
	// Three same-function sandboxes become idle at 1s (A), 2s (B), and 3s (C) with 10s TTL.
	// At 11s, A expires -> remaining idle list must be [B, C] (not [C, B]).
	// At 11.5s, arrival claims C (most recent), leaving B to expire at 12s.
	// At 12.5s (while C is still busy), arrival must be a cold start.
	sched := newMockScheduler(0, 1.0, false)
	var outcomes []RequestOutcome
	eng, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 4096,
		WorkerCPUs:  4,
		BaseTTL:     10 * time.Second,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        3,
		OnOutcome:   func(o RequestOutcome) { outcomes = append(outcomes, o) },
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// Launch A, B, C concurrently so all three create distinct sandboxes finishing at 1s, 2s, 3s.
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: 1 * time.Second, FnID: 7, MemReqMB: 256})
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: 2 * time.Second, FnID: 7, MemReqMB: 256})
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: 3 * time.Second, FnID: 7, MemReqMB: 256})

	// At 11.5s (after A expired at 11s), run a 2s request that must claim C.
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: int64(11500 * time.Millisecond), ExecDuration: 2 * time.Second, FnID: 7, MemReqMB: 256})
	// At 12.5s (after B expired at 12s while C is busy until 13.5s), must be a cold start.
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: int64(12500 * time.Millisecond), ExecDuration: 500 * time.Millisecond, FnID: 7, MemReqMB: 256})

	sum := eng.Run()
	if sum.WarmHits != 1 || sum.ColdStarts != 4 {
		t.Fatalf("LIFO order broken: WarmHits=%d ColdStarts=%d, want WarmHits=1 ColdStarts=4", sum.WarmHits, sum.ColdStarts)
	}
	// Verify outcome for the 12.5s arrival (finishes at 13.0s) was cold.
	found125 := false
	for _, o := range outcomes {
		if o.ArrivalNs == int64(12500*time.Millisecond) {
			found125 = true
			if o.ActualWarm {
				t.Fatalf("expected 12.5s arrival to be cold after B expired at 12s, got warm: %+v", o)
			}
		}
	}
	if !found125 {
		t.Fatal("missing outcome for 12.5s arrival")
	}
}

func TestTTLSingleClampAfterScale(t *testing.T) {
	// Raw p95 IAT = 3s (< MinTTL = 5s), TTLScale = 2.0.
	// Single clamp after scaling: clamp(3s * 2.0, 5s, 300s) = 6s.
	// (Double clamping would yield clamp(3s, 5s) * 2.0 = 10s.)
	sched := newMockScheduler(0, 2.0, false)
	eng, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 1024,
		BaseTTL:     45 * time.Second,
		MinTTL:      5 * time.Second,
		MaxTTL:      300 * time.Second,
		AdaptiveTTL: true,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        4,
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	// Arrivals at 0s, 3s, 6s -> two IAT samples of 3s -> p95 = 3s -> 3s * 2.0 = 6s.
	// Third request finishes at 7s, expires at 7s + 6s = 13s.
	for i := 0; i < 3; i++ {
		eng.ScheduleArrival(scheduler.Request{
			ArrivalNs:    int64(time.Duration(i*3) * time.Second),
			ExecDuration: time.Second,
			FnID:         9,
			MemReqMB:     128,
		})
	}
	sum := eng.Run()
	if sum.SimEndNs != int64(13*time.Second) {
		t.Fatalf("SimEndNs = %v, want 13s (single clamp after scale)", time.Duration(sum.SimEndNs))
	}
}

func TestOfferAndEvictEventsOrder(t *testing.T) {
	// Verify EventOffer is emitted on idle transition and EventEvict on both
	// forced LRU/priority eviction and TTL expiry with exact worker/fn/time fields.
	sched := newMockScheduler(0, 1.0, false)
	var log []Event
	eng, err := NewEngine(Config{
		Workers:     1,
		WorkerRAMMB: 512,
		WorkerCPUs:  4,
		BaseTTL:     10 * time.Second,
		EvictPolicy: EvictLRU,
		ColdBootFn:  func(uint32) time.Duration { return 0 },
		Seed:        6,
		OnEvent: func(ev Event) {
			if ev.Kind == EventOffer || ev.Kind == EventEvict {
				log = append(log, ev)
			}
		},
	}, sched)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// fn1 (512MB) arrives at 0s, completes at 1s -> EventOffer(w=0, fn=1, t=1s).
	// fn2 (512MB) arrives at 2s -> force-evicts fn1 -> EventEvict(w=0, fn=1, t=2s, forced=true),
	// then completes at 3s -> EventOffer(w=0, fn=2, t=3s),
	// then TTL expires at 13s -> EventEvict(w=0, fn=2, t=13s, forced=false).
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: 0, ExecDuration: time.Second, FnID: 1, MemReqMB: 512})
	eng.ScheduleArrival(scheduler.Request{ArrivalNs: int64(2 * time.Second), ExecDuration: time.Second, FnID: 2, MemReqMB: 512})
	eng.Run()

	want := []struct {
		kind   EventKind
		timeNs int64
		worker uint32
		fn     uint32
		memMB  uint32
		forced bool
	}{
		{EventOffer, int64(1 * time.Second), 0, 1, 0, false},
		{EventEvict, int64(2 * time.Second), 0, 1, 512, true},
		{EventOffer, int64(3 * time.Second), 0, 2, 0, false},
		{EventEvict, int64(13 * time.Second), 0, 2, 512, false},
	}

	if len(log) != len(want) {
		t.Fatalf("got %d OFFER/EVICT events (%+v), want %d", len(log), log, len(want))
	}
	for i, w := range want {
		got := log[i]
		if got.Kind != w.kind || got.TimeNs != w.timeNs || got.WorkerID != w.worker || got.FnID != w.fn || got.MemMB != w.memMB || got.Forced != w.forced {
			t.Fatalf("event[%d] = {kind:%d t:%v w:%d fn:%d mem:%d forced:%v}, want {kind:%d t:%v w:%d fn:%d mem:%d forced:%v}",
				i, got.Kind, time.Duration(got.TimeNs), got.WorkerID, got.FnID, got.MemMB, got.Forced,
				w.kind, time.Duration(w.timeNs), w.worker, w.fn, w.memMB, w.forced)
		}
	}
	if len(sched.evicts) != 2 || sched.evicts[0].MemMB != 512 || sched.evicts[1].MemMB != 512 {
		t.Fatalf("expected EvictEvent.MemMB=512 forwarded to scheduler, got %+v", sched.evicts)
	}
}
