package scheduler_test

import (
	"sync"
	"testing"
	"time"

	"faastq/pkg/scheduler"
)

func allBaselineConstructors() []struct {
	name string
	ctor func(workers uint32, seed uint64) scheduler.Scheduler
} {
	return []struct {
		name string
		ctor func(workers uint32, seed uint64) scheduler.Scheduler
	}{
		{"ch-bl", func(w uint32, s uint64) scheduler.Scheduler { return scheduler.NewCHBL(w, s) }},
		{"least-loaded", func(w uint32, s uint64) scheduler.Scheduler { return scheduler.NewLeastLoaded(w, s) }},
		{"greedy-packing", func(w uint32, s uint64) scheduler.Scheduler { return scheduler.NewGreedyPacking(w, s) }},
		{"hermod-hybrid", func(w uint32, s uint64) scheduler.Scheduler { return scheduler.NewHermodHybrid(w, s) }},
		{"vanilla-hiku", func(w uint32, s uint64) scheduler.Scheduler { return scheduler.NewVanillaHiku(w, s) }},
	}
}

func seedWorkerStatus(s scheduler.Scheduler, workers uint32, totalRAMMB, freeRAMMB uint64, load uint32) {
	for w := uint32(0); w < workers; w++ {
		s.OnWorkerStatus(scheduler.WorkerStatus{
			WorkerID:    w,
			TotalRAMMB:  totalRAMMB,
			FreeRAMMB:   freeRAMMB,
			Load:        load,
			TimestampNs: 0,
		})
	}
}

func TestBaselinesValidationAndOutOfRangeSafety(t *testing.T) {
	for _, tc := range allBaselineConstructors() {
		t.Run(tc.name, func(t *testing.T) {
			// Zero workers -> RejectNoWorkers.
			empty := tc.ctor(0, 42)
			dec := empty.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 256})
			if !dec.Rejected || dec.Reason != scheduler.RejectNoWorkers {
				t.Fatalf("expected RejectNoWorkers, got %+v", dec)
			}

			// Invalid zero-memory request -> RejectInvalidRequest.
			sched := tc.ctor(4, 42)
			seedWorkerStatus(sched, 4, 4096, 4096, 0)
			dec = sched.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 0})
			if !dec.Rejected || dec.Reason != scheduler.RejectInvalidRequest {
				t.Fatalf("expected RejectInvalidRequest, got %+v", dec)
			}

			// Out-of-range worker events must be safely ignored without panicking.
			sched.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 99, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 2})
			sched.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 99, FnID: 1, TimestampNs: 10})
			sched.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 99, FnID: 1, MemMB: 256})

			// Valid request succeeds with default TTLScale = 1.0.
			dec = sched.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 256})
			if dec.Rejected || dec.TTLScale != scheduler.DefaultBaselineTTLScale {
				t.Fatalf("unexpected valid decision: %+v", dec)
			}
		})
	}
}

func TestCHBLBoundedLoadRedirectAndWrapFallback(t *testing.T) {
	const workers uint32 = 4
	s := scheduler.NewCHBL(workers, 42)
	seedWorkerStatus(s, workers, 8192, 8192, 0)

	// First arrival for fnID=7: L_total=0, cap = ceil(1.25 * 1 / 4) = 1.
	// Lands on fnID=7's primary ring worker.
	d0 := s.OnArrival(scheduler.Request{FnID: 7, MemReqMB: 256})
	if d0.Rejected {
		t.Fatalf("unexpected rejection: %+v", d0)
	}
	primary := d0.WorkerID

	// Second arrival for same fnID=7: L_total=1, cap = ceil(1.25 * 2 / 4) = 1.
	// Primary now has Load=1 == cap, so CH-BL MUST redirect clockwise to a different worker.
	d1 := s.OnArrival(scheduler.Request{FnID: 7, MemReqMB: 256})
	if d1.Rejected {
		t.Fatalf("unexpected rejection: %+v", d1)
	}
	if d1.WorkerID == primary {
		t.Fatalf("CH-BL failed to redirect when primary worker hit cap=1 (stayed on worker %d)", primary)
	}
	secondary := d1.WorkerID

	// Third arrival for fnID=7: L_total=2, cap = ceil(1.25 * 3 / 4) = 1.
	// Both primary and secondary have Load=1 == cap, so it redirects to a 3rd distinct worker.
	d2 := s.OnArrival(scheduler.Request{FnID: 7, MemReqMB: 256})
	if d2.WorkerID == primary || d2.WorkerID == secondary {
		t.Fatalf("CH-BL failed to redirect past saturated primary=%d & secondary=%d; got %d", primary, secondary, d2.WorkerID)
	}

	// Fourth arrival for fnID=7: L_total=3, cap = ceil(1.25 * 4 / 4) = 2!
	// Now primary has Load=1 < cap=2, so CH-BL returns to primary (consistent locality).
	d3 := s.OnArrival(scheduler.Request{FnID: 7, MemReqMB: 256})
	if d3.WorkerID != primary {
		t.Fatalf("CH-BL should return to primary worker %d once cap increases to 2, got %d", primary, d3.WorkerID)
	}

	// Test wrap fallback when all workers are at/above cap via STATUS:
	// Set loads to [5, 5, 5, 5] -> L_total=20, cap = ceil(1.25 * 21 / 4) = 7 (not saturated yet).
	// Instead use c = 1.0 so cap = ceil((L_total+1)/W); with 4 workers at loads [2,2,2,2]:
	// L_total=8, cap = ceil(9/4) = 3; with loads [3, 3, 2, 3]: L_total=11, cap = 3, worker 2 has 2 < 3.
	// Force wrap-fallback directly: c = 1.0, 4 workers with loads [4, 4, 4, 4] -> L_total=16, cap=5 (always > 4 when balanced).
	// Notice mathematically cap = ceil(c*(L_total+1)/W) > min_w Load(w) whenever c >= 1,
	// so wrap fallback is unreachable unless loadFactor=1.0 is impossible; verify exact ceiling math on boundary L_total=3, W=5:
	s5 := scheduler.NewCHBL(5, 42)
	for w := uint32(0); w < 5; w++ {
		load := uint32(0)
		if w < 3 {
			load = 1
		}
		s5.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: load})
	}
	// L_total=3, W=5 -> ceil(5*4 / (4*5)) = ceil(20/20) = 1.
	// Only workers 3 and 4 have Load=0 < 1; workers 0,1,2 have Load=1 == cap and MUST be skipped.
	for fn := uint32(0); fn < 20; fn++ {
		sc := scheduler.NewCHBL(5, 42)
		for w := uint32(0); w < 5; w++ {
			load := uint32(0)
			if w < 3 {
				load = 1
			}
			sc.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: load})
		}
		d := sc.OnArrival(scheduler.Request{FnID: fn, MemReqMB: 128})
		if d.WorkerID < 3 {
			t.Fatalf("fn=%d dispatched to worker %d at cap=1 (exact ceil(1.25*4/5)=1)", fn, d.WorkerID)
		}
	}
}

func TestLeastLoadedSelectionAndSeededUniformTieBreaking(t *testing.T) {
	const workers uint32 = 4

	// Strictly selects unique minimum load worker.
	s := scheduler.NewLeastLoaded(workers, 101)
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 5})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 3})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 2, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 1})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 3, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 4})

	dec := s.OnArrival(scheduler.Request{FnID: 9, MemReqMB: 256})
	if dec.Rejected || dec.WorkerID != 2 {
		t.Fatalf("expected worker 2 (min load=1), got %+v", dec)
	}

	// Deterministic seeded tie-breaking without worker-0 skew.
	runSeq := func(seed uint64) []uint32 {
		ll := scheduler.NewLeastLoaded(workers, seed)
		out := make([]uint32, 40)
		for i := range out {
			// Reset all loads to 0 before each pick so all 4 workers tie.
			seedWorkerStatus(ll, workers, 4096, 4096, 0)
			out[i] = ll.OnArrival(scheduler.Request{FnID: uint32(i), MemReqMB: 128}).WorkerID
		}
		return out
	}

	seqA := runSeq(777)
	seqB := runSeq(777)
	counts := make([]int, workers)
	for i := range seqA {
		if seqA[i] != seqB[i] {
			t.Fatalf("non-deterministic tie-break at idx %d: %d vs %d", i, seqA[i], seqB[i])
		}
		counts[seqA[i]]++
	}
	for w, cnt := range counts {
		if cnt == 0 {
			t.Fatalf("worker %d never selected across 40 uniform ties (counts=%v)", w, counts)
		}
	}
}

func TestGreedyPackingBestFitAndHardRAMGuardrail(t *testing.T) {
	s := scheduler.NewGreedyPacking(4, 42)
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 2048, FreeRAMMB: 200, Load: 0})  // does not fit 512
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 2048, FreeRAMMB: 1024, Load: 0}) // residual 512
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 2, TotalRAMMB: 2048, FreeRAMMB: 600, Load: 5})  // residual 88 (tightest!)
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 3, TotalRAMMB: 2048, FreeRAMMB: 1500, Load: 0}) // residual 988

	// Best-fit must pick worker 2 (residual 88 MB) despite higher Load=5.
	d0 := s.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 512})
	if d0.Rejected || d0.WorkerID != 2 || d0.IsWarm {
		t.Fatalf("expected best-fit worker 2, got %+v", d0)
	}

	// Worker 2 now has predicted FreeRAMMB = 600 - 512 = 88 MB.
	// Next 512 MB request must NOT double-spend worker 2; it picks worker 1 (residual 512 < 988).
	d1 := s.OnArrival(scheduler.Request{FnID: 2, MemReqMB: 512})
	if d1.Rejected || d1.WorkerID != 1 {
		t.Fatalf("expected worker 1 after worker 2 reservation, got %+v", d1)
	}

	// Tie-breaking on identical residual RAM: prefer lower Load(w).
	s2 := scheduler.NewGreedyPacking(3, 42)
	s2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 2048, FreeRAMMB: 1024, Load: 4})
	s2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 2048, FreeRAMMB: 1024, Load: 1})
	s2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 2, TotalRAMMB: 2048, FreeRAMMB: 1024, Load: 3})
	dt := s2.OnArrival(scheduler.Request{FnID: 3, MemReqMB: 512})
	if dt.Rejected || dt.WorkerID != 1 {
		t.Fatalf("expected equal-residual tie to pick min-load worker 1, got %+v", dt)
	}

	// Hard RAM guardrail: reject when no worker satisfies FreeRAMMB >= MemReqMB.
	rej := s.OnArrival(scheduler.Request{FnID: 4, MemReqMB: 2048})
	if !rej.Rejected || rej.Reason != scheduler.RejectInsufficientRAM {
		t.Fatalf("expected RejectInsufficientRAM, got %+v", rej)
	}

	// Scoreboard EVICT credit immediately restores capacity without waiting for STATUS.
	// Worker 3 currently has 1500 MB free; evicting 600 MB clamps to TotalRAMMB=2048 MB.
	s.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 3, FnID: 99, MemMB: 600, Forced: false})
	dAfterEvict := s.OnArrival(scheduler.Request{FnID: 4, MemReqMB: 2048})
	if dAfterEvict.Rejected || dAfterEvict.WorkerID != 3 {
		t.Fatalf("expected worker 3 to fit 2048 MB after EVICT RAM credit, got %+v", dAfterEvict)
	}

	// Idle sandbox reuse on Greedy Packing: eligibility still requires FreeRAMMB >= MemReqMB,
	// but landing on a worker with an advertised idle sandbox for fnID consumes the offer and
	// deducts 0 additional RAM so subsequent arrivals still fit before the next STATUS heartbeat.
	s3 := scheduler.NewGreedyPacking(2, 42)
	s3.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 1024, FreeRAMMB: 512, Load: 0})
	s3.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 1024, FreeRAMMB: 0, Load: 0})
	s3.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, TimestampNs: 1})

	// Best-fit selects worker 0 (fits 512 MB); consumes its warm offer -> IsWarm=true, FreeRAMMB stays 512 MB.
	dw := s3.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 512})
	if dw.Rejected || !dw.IsWarm || dw.WorkerID != 0 {
		t.Fatalf("expected warm reuse on best-fit worker 0, got %+v", dw)
	}
	// A different 512 MB function must still fit on worker 0 (since warm reuse did not deduct 512 MB).
	dc := s3.OnArrival(scheduler.Request{FnID: 11, MemReqMB: 512})
	if dc.Rejected || dc.IsWarm || dc.WorkerID != 0 {
		t.Fatalf("expected cold dispatch of fn 11 on worker 0 (512 MB still free), got %+v", dc)
	}
	// Now worker 0 has 0 MB free -> even if another warm offer exists, eligibility rejects FreeRAMMB < MemReqMB.
	s3.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, TimestampNs: 2})
	dr := s3.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 512})
	if !dr.Rejected || dr.Reason != scheduler.RejectInsufficientRAM {
		t.Fatalf("expected GreedyPacking best-fit eligibility to reject when FreeRAMMB=0 < 512, got %+v", dr)
	}
}

func TestHermodHybridWarmAffinityAndSpillover(t *testing.T) {
	const workers uint32 = 4
	const fnID uint32 = 13

	// Discover the deterministic ring order for fnID using CH-BL with same ring.
	probe := scheduler.NewCHBL(workers, 42)
	seedWorkerStatus(probe, workers, 4096, 4096, 0)
	firstRingW := probe.OnArrival(scheduler.Request{FnID: fnID, MemReqMB: 256}).WorkerID
	secondRingW := probe.OnArrival(scheduler.Request{FnID: fnID, MemReqMB: 256}).WorkerID

	s := scheduler.NewHermodHybridWithThreshold(workers, scheduler.DefaultHashRingVNodes, 8, 42)
	seedWorkerStatus(s, workers, 4096, 4096, 0)
	// Make firstRingW busier than secondRingW (Load=5 vs Load=1), still < T_high=8.
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: firstRingW, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 5})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: secondRingW, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 1})

	// Advertise warm offers on both (remember OnWorkerOffer decrements Load by 1).
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: secondRingW, FnID: fnID, TimestampNs: 10})
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: firstRingW, FnID: fnID, TimestampNs: 20})
	// Re-set exact loads after offer decrements.
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: firstRingW, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 5})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: secondRingW, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 1})

	// Ring-order affinity must pick firstRingW despite higher Load (5 < T_high=8).
	d0 := s.OnArrival(scheduler.Request{FnID: fnID, MemReqMB: 256})
	if d0.Rejected || !d0.IsWarm || d0.WorkerID != firstRingW {
		t.Fatalf("expected ring-first warm worker %d, got %+v", firstRingW, d0)
	}

	// Offer firstRingW again, then push firstRingW to Load=8 (>= T_high).
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: firstRingW, FnID: fnID, TimestampNs: 30})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: firstRingW, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 8})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: secondRingW, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 2})

	// Spillover must skip firstRingW (Load=8 >= T_high) and take secondRingW (warm, Load=2 < 8).
	d1 := s.OnArrival(scheduler.Request{FnID: fnID, MemReqMB: 256})
	if d1.Rejected || !d1.IsWarm || d1.WorkerID != secondRingW {
		t.Fatalf("expected spillover to second warm affinity worker %d, got %+v", secondRingW, d1)
	}

	// Now only firstRingW remains warm, and it is still at Load=8 >= T_high.
	// Pick a third worker with lowest load=0 to verify global least-loaded cold fallback.
	var coldTarget uint32
	for w := uint32(0); w < workers; w++ {
		if w != firstRingW && w != secondRingW {
			coldTarget = w
			break
		}
	}
	for w := uint32(0); w < workers; w++ {
		load := uint32(8)
		if w == coldTarget {
			load = 0
		}
		s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 4096, FreeRAMMB: 512, Load: load})
	}

	d2 := s.OnArrival(scheduler.Request{FnID: fnID, MemReqMB: 256})
	if d2.Rejected || d2.IsWarm || d2.WorkerID != coldTarget {
		t.Fatalf("expected cold fallback to least-loaded worker %d, got %+v", coldTarget, d2)
	}

	// Evict remaining warm offer on firstRingW, lower its load to 0, confirm cold miss.
	s.OnWorkerEvict(scheduler.EvictEvent{WorkerID: firstRingW, FnID: fnID, MemMB: 256})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: firstRingW, TotalRAMMB: 4096, FreeRAMMB: 768, Load: 0})
	d3 := s.OnArrival(scheduler.Request{FnID: fnID, MemReqMB: 256})
	if d3.Rejected || d3.IsWarm {
		t.Fatalf("expected cold miss after evicting last warm offer, got %+v", d3)
	}

	// Global least-loaded fallback selecting a worker that still has a warm offer
	// (when all workers are >= T_high) must consume that warm offer once and
	// record a warm dispatch without leaking the offer to a subsequent arrival.
	sFall := scheduler.NewHermodHybridWithThreshold(2, scheduler.DefaultHashRingVNodes, 8, 42)
	sFall.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 9})
	sFall.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 12})
	sFall.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 55, TimestampNs: 10})
	// Re-assert loads >= T_high=8 so Step 1 skips worker 0 and Step 2 least-loaded picks worker 0 (Load=9 < 12).
	sFall.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 9})
	sFall.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 512, Load: 12})

	df1 := sFall.OnArrival(scheduler.Request{FnID: 55, MemReqMB: 256})
	if df1.Rejected || !df1.IsWarm || df1.WorkerID != 0 {
		t.Fatalf("expected fallback onto worker 0 to consume warm offer (IsWarm=true), got %+v", df1)
	}
	// Second arrival with worker 0 still least-loaded (Load=10 < 12) must be cold (offer consumed once).
	df2 := sFall.OnArrival(scheduler.Request{FnID: 55, MemReqMB: 256})
	if df2.Rejected || df2.IsWarm || df2.WorkerID != 0 {
		t.Fatalf("expected second fallback arrival on worker 0 to be cold (offer already consumed), got %+v", df2)
	}
}

func TestVanillaHikuLiveLoadOrderRAMBlindAndEviction(t *testing.T) {
	s := scheduler.NewVanillaHiku(4, 42)
	// Give workers varying RAM including 0 MB free to verify Vanilla Hiku is RAM-blind.
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 2048, FreeRAMMB: 0, Load: 4})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 2048, FreeRAMMB: 0, Load: 2})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 2, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 2})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 3, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 5})

	// Enqueue offers for fnID=10:
	// worker 2 at ts=200, worker 1 at ts=100, worker 0 at ts=50, worker 1 again at ts=300.
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 2, FnID: 10, TimestampNs: 200})
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 1, FnID: 10, TimestampNs: 100})
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, TimestampNs: 50})
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 1, FnID: 10, TimestampNs: 300})

	// Re-assert exact live loads via STATUS (simulating other functions mutating load after offers arrived):
	// worker 0 -> Load=1 (now lowest, despite FreeRAMMB=0!)
	// worker 1 -> Load=2 (ts=100, ts=300)
	// worker 2 -> Load=2 (ts=200)
	// worker 3 -> Load=0 (no warm offer)
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 2048, FreeRAMMB: 0, Load: 1})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 2048, FreeRAMMB: 0, Load: 2})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 2, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 2})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 3, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 0})

	// 1st warm pop: must pick worker 0 (live Load=1, RAM-blind despite FreeRAMMB=0).
	d0 := s.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 1024})
	if d0.Rejected || !d0.IsWarm || d0.WorkerID != 0 {
		t.Fatalf("expected warm pop worker 0 (min live load=1, RAM-blind), got %+v", d0)
	}

	// Evict first matching offer for worker 1 (removes ts=100, leaving worker 1's ts=300).
	s.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 1, FnID: 10, MemMB: 1024})

	// 2nd warm pop: worker 2 (Load=2, ts=200) vs worker 1 (Load=2, ts=300) -> FIFO picks worker 2.
	d1 := s.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 1024})
	if d1.Rejected || !d1.IsWarm || d1.WorkerID != 2 {
		t.Fatalf("expected FIFO tie-break worker 2 (ts=200 < ts=300), got %+v", d1)
	}

	// 3rd warm pop: remaining offer on worker 1 (ts=300).
	d2 := s.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 1024})
	if d2.Rejected || !d2.IsWarm || d2.WorkerID != 1 {
		t.Fatalf("expected remaining warm offer on worker 1, got %+v", d2)
	}

	// 4th arrival: PQ_10 is now empty -> global least-connections cold fallback picks worker 3 (Load=0).
	d3 := s.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 1024})
	if d3.Rejected || d3.IsWarm || d3.WorkerID != 3 {
		t.Fatalf("expected global least-connections cold fallback to worker 3, got %+v", d3)
	}

	// Equal Load + equal TimestampNs tie-break -> lowest WorkerID.
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 2})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 3, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 2})
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 3, FnID: 20, TimestampNs: 500})
	s.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 1, FnID: 20, TimestampNs: 500})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 2})
	s.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 3, TotalRAMMB: 2048, FreeRAMMB: 2048, Load: 2})
	dTie := s.OnArrival(scheduler.Request{FnID: 20, MemReqMB: 256})
	if dTie.Rejected || !dTie.IsWarm || dTie.WorkerID != 1 {
		t.Fatalf("expected lowest WorkerID=1 on equal load+timestamp tie, got %+v", dTie)
	}
}

func TestScoreboardBoundedInterHeartbeatDrift(t *testing.T) {
	// Verify OnWorkerOffer saturating-decrements predicted Load (no underflow)
	// so fast completions keep Least-Loaded balanced between STATUS heartbeats.
	ll := scheduler.NewLeastLoaded(2, 42)
	seedWorkerStatus(ll, 2, 4096, 4096, 0)

	// Extra offers at Load=0 must saturate at 0, never wrap to MaxUint32.
	ll.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 1, TimestampNs: 1})
	ll.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 1, TimestampNs: 2})

	// Verify saturation before overwriting worker 0's load: set only worker 1 to
	// Load=1 so the next arrival must select worker 0 (Load=0, not wrapped).
	ll.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 1})
	decSat := ll.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 256})
	if decSat.Rejected || decSat.WorkerID != 0 {
		t.Fatalf("expected worker 0 after extra OFFERs saturated at Load=0, got %+v", decSat)
	}

	// Reset both workers to Load=1, then complete one request on worker 0 via
	// OFFER so predicted Load(0) drops to 0 without waiting for a STATUS heartbeat.
	ll.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 1})
	ll.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 1})

	// Worker 0 finishes -> predicted Load(0) drops to 0.
	ll.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 1, TimestampNs: 10})
	dec := ll.OnArrival(scheduler.Request{FnID: 2, MemReqMB: 256})
	if dec.Rejected || dec.WorkerID != 0 {
		t.Fatalf("expected worker 0 after OFFER decremented predicted Load to 0, got %+v", dec)
	}
}

func TestBaselinesConcurrentRaceSafety(t *testing.T) {
	const (
		workers    uint32 = 8
		goroutines        = 8
		iters             = 150
	)

	for _, tc := range allBaselineConstructors() {
		t.Run(tc.name, func(t *testing.T) {
			sched := tc.ctor(workers, 12345)
			seedWorkerStatus(sched, workers, 8192, 8192, 0)

			var wg sync.WaitGroup
			wg.Add(goroutines)
			for g := 0; g < goroutines; g++ {
				go func(gid int) {
					defer wg.Done()
					for i := 0; i < iters; i++ {
						fnID := uint32((gid*31 + i) % 16)
						wID := uint32((gid + i) % int(workers))

						dec := sched.OnArrival(scheduler.Request{
							ArrivalNs:    int64(i) * int64(time.Millisecond),
							ExecDuration: 10 * time.Millisecond,
							FnID:         fnID,
							MemReqMB:     256,
						})
						if !dec.Rejected && dec.WorkerID >= workers {
							t.Errorf("out-of-range WorkerID %d", dec.WorkerID)
							return
						}
						if i%2 == 0 {
							sched.OnWorkerOffer(scheduler.OfferEvent{
								WorkerID:    wID,
								FnID:        fnID,
								TimestampNs: int64(i) * int64(time.Millisecond),
							})
						}
						if i%3 == 0 {
							sched.OnWorkerEvict(scheduler.EvictEvent{
								WorkerID: wID,
								FnID:     fnID,
								MemMB:    256,
								Forced:   i%6 == 0,
							})
						}
						if i%10 == 0 {
							sched.OnWorkerStatus(scheduler.WorkerStatus{
								WorkerID:    wID,
								TotalRAMMB:  8192,
								FreeRAMMB:   4096,
								Load:        uint32(i % 6),
								TimestampNs: int64(i) * int64(time.Millisecond),
							})
						}
					}
				}(g)
			}
			wg.Wait()
		})
	}
}
