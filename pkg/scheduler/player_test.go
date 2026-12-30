package scheduler_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"faastq/pkg/scheduler"
)

func TestPlayerValidationAndOutOfRangeSafety(t *testing.T) {
	empty := scheduler.NewFaaSTQStatic(0, 42)
	if dec := empty.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 256}); !dec.Rejected || dec.Reason != scheduler.RejectNoWorkers {
		t.Fatalf("expected RejectNoWorkers, got %+v", dec)
	}

	p := scheduler.NewFaaSTQStatic(4, 42)
	seedWorkerStatus(p, 4, 4096, 4096, 0)

	if dec := p.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 0}); !dec.Rejected || dec.Reason != scheduler.RejectInvalidRequest {
		t.Fatalf("expected RejectInvalidRequest, got %+v", dec)
	}

	// Out-of-range worker events and lifecycle calls must never panic.
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 99, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 1})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 99, FnID: 1, TimestampNs: 1})
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 99, FnID: 1, MemMB: 256})
	if ep := p.MarkWorkerDead(99); ep != 0 {
		t.Fatalf("MarkWorkerDead(out-of-range) = %d, want 0", ep)
	}
	if ep := p.BumpWorkerEpoch(99); ep != 0 {
		t.Fatalf("BumpWorkerEpoch(out-of-range) = %d, want 0", ep)
	}
	if _, ok := p.WorkerSnapshot(99); ok {
		t.Fatalf("WorkerSnapshot(out-of-range) returned ok=true")
	}
}

func TestPlayerHardRAMGuardrailAcrossAllPlaybooksAndWarmMemoryFullHit(t *testing.T) {
	for id := scheduler.PlaybookID(0); id < scheduler.NumPlaybooks; id++ {
		t.Run(id.String(), func(t *testing.T) {
			p := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
				Workers:         4,
				Shards:          8,
				InitialPlaybook: id,
				Seed:            77,
			})
			// Every worker has only 256 MB free (insufficient for a 512 MB cold start).
			seedWorkerStatus(p, 4, 2048, 256, 0)

			// Cold request requiring 512 MB MUST be rejected under every Playbook.
			for i := 0; i < 20; i++ {
				dec := p.OnArrival(scheduler.Request{FnID: uint32(100 + i), MemReqMB: 512})
				if !dec.Rejected || dec.Reason != scheduler.RejectInsufficientRAM {
					t.Fatalf("playbook %s violated Hard RAM Guardrail on cold start: %+v", id, dec)
				}
			}

			// Warm hit on a memory-full worker (FreeRAMMB=0 < MemReqMB=512) MUST succeed
			// with 0 RAM deduction because the idle sandbox is already resident in UsedRAM.
			p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 2, TotalRAMMB: 2048, FreeRAMMB: 0, Load: 1})
			p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 2, FnID: 7, WorkerEpoch: 0, TimestampNs: 10})
			// OFFER decremented Load from 1 -> 0; FreeRAMMB remains 0.
			decWarm := p.OnArrival(scheduler.Request{FnID: 7, MemReqMB: 512})
			if decWarm.Rejected || !decWarm.IsWarm || decWarm.WorkerID != 2 {
				t.Fatalf("playbook %s falsely rejected warm hit on memory-full worker 2: %+v", id, decWarm)
			}
			if decWarm.TTLScale != scheduler.DefaultPlaybooks[id].TTLScale {
				t.Fatalf("TTLScale = %v, want %v", decWarm.TTLScale, scheduler.DefaultPlaybooks[id].TTLScale)
			}
			ws, _ := p.WorkerSnapshot(2)
			if ws.Load != 1 || ws.FreeRAMMB != 0 {
				t.Fatalf("unexpected worker 2 state after warm hit: %+v (want Load=1, FreeRAMMB=0)", ws)
			}
		})
	}
}

func TestPlayerTwoLevelLazyInvalidationNoCrossFunctionFalseEvict(t *testing.T) {
	p := scheduler.NewFaaSTQStatic(2, 42)
	// Worker 0 has 0 MB free so any cold fallback onto worker 0 is impossible;
	// worker 1 has 0 MB free as well so only valid warm hits can succeed!
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 2048, FreeRAMMB: 0, Load: 0})
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 2048, FreeRAMMB: 0, Load: 0})

	// Worker 0 advertises 2 idle sandboxes of fnA (10) and 1 idle sandbox of fnB (20).
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: 0, TimestampNs: 1})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: 0, TimestampNs: 2})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 20, WorkerEpoch: 0, TimestampNs: 3})

	// Evict fnB (20) on worker 0 -> must NOT bump WorkerEpoch or invalidate fnA (10)!
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 0, FnID: 20, MemMB: 0, Forced: false})
	ws0, _ := p.WorkerSnapshot(0)
	if ws0.Epoch != 0 {
		t.Fatalf("OnWorkerEvict bumped WorkerEpoch to %d, want 0", ws0.Epoch)
	}

	// fnB must no longer have a warm offer (rejected because FreeRAMMB=0).
	if dec := p.OnArrival(scheduler.Request{FnID: 20, MemReqMB: 256}); !dec.Rejected {
		t.Fatalf("expected evicted fnB to have no warm offer, got %+v", dec)
	}

	// Evict 1 of the 2 idle sandboxes of fnA (10) on worker 0.
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 0, FnID: 10, MemMB: 0, Forced: true})

	// 1st arrival of fnA MUST still reuse the 1 remaining warm sandbox on worker 0!
	d1 := p.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 256})
	if d1.Rejected || !d1.IsWarm || d1.WorkerID != 0 {
		t.Fatalf("expected 1st fnA arrival to reuse remaining warm sandbox on worker 0, got %+v", d1)
	}

	// 2nd arrival of fnA MUST lazily discard the extra stale heap entry (idleCount == 0).
	d2 := p.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 256})
	if !d2.Rejected || d2.Reason != scheduler.RejectInsufficientRAM {
		t.Fatalf("expected 2nd fnA arrival to discard stale heap offer and reject (FreeRAMMB=0), got %+v", d2)
	}

	// Now test worker-wide Epoch invalidation (crash / resync):
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 30, WorkerEpoch: 0, TimestampNs: 10})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 31, WorkerEpoch: 0, TimestampNs: 11})

	// BumpWorkerEpoch (reconnect resync) invalidates ALL pre-resync offers from worker 0.
	newEp := p.BumpWorkerEpoch(0)
	if newEp != 1 {
		t.Fatalf("BumpWorkerEpoch = %d, want 1", newEp)
	}
	if dec := p.OnArrival(scheduler.Request{FnID: 30, MemReqMB: 256}); !dec.Rejected {
		t.Fatalf("expected pre-resync fn 30 offer to be invalidated, got %+v", dec)
	}
	if dec := p.OnArrival(scheduler.Request{FnID: 31, MemReqMB: 256}); !dec.Rejected {
		t.Fatalf("expected pre-resync fn 31 offer to be invalidated, got %+v", dec)
	}

	// New offer stamped with the new Epoch=1 is accepted and reusable; MarkWorkerDead wipes it.
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 30, WorkerEpoch: newEp, TimestampNs: 12})
	p.MarkWorkerDead(0)
	if dec := p.OnArrival(scheduler.Request{FnID: 30, MemReqMB: 256}); !dec.Rejected {
		t.Fatalf("expected dead worker 0 offer to be invalidated, got %+v", dec)
	}
}

func TestPlayerMaxRescoreStepsBoundedAfterPlaybookSwap(t *testing.T) {
	// Start in Memory-Tight (CPU=3, RAM=10, Thresh=8): RAM dominates score.
	p := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         6,
		Shards:          4,
		InitialPlaybook: scheduler.PlaybookMemoryTight,
		Seed:            99,
	})

	// Construct 6 workers where under Memory-Tight (Epoch 1), workers 0..5 have
	// strictly ascending scores:
	//   w=0..4: high Load=3, very low usedRAM (0%, 2%, 4%, 6%, 8%) -> scores ~1125..1925
	//   w=5:    Load=0, 40% usedRAM -> score 4000 (sits at bottom of Memory-Tight heap!)
	// Under Burst-Spread (Epoch 2, CPU=10, RAM=4, Thresh=4):
	//   w=0..4: Load=3 (loadNorm=750) -> scores >= 7500 (terrible!)
	//   w=5:    Load=0 (loadNorm=0), 40% usedRAM -> score 1600 (BEST!)
	for w := uint32(0); w < 5; w++ {
		freeRAM := uint64(10000 - w*200)
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: freeRAM, Load: 3})
		p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: w, FnID: 1, WorkerEpoch: 0, TimestampNs: int64(w)})
		// Restore Load=3 after OFFER decrement so Burst-Spread sees Load=3.
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: freeRAM, Load: 3})
	}
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 5, TotalRAMMB: 10000, FreeRAMMB: 6000, Load: 0})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 5, FnID: 1, WorkerEpoch: 0, TimestampNs: 5})
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 5, TotalRAMMB: 10000, FreeRAMMB: 6000, Load: 0})

	// Atomically swap Playbook to Burst-Spread (Epoch = 2).
	pb, changed := p.Playbooks().Swap(scheduler.PlaybookBurstSpread)
	if !changed || pb.Epoch != 2 {
		t.Fatalf("expected Burst-Spread Epoch 2, got pb=%+v changed=%v", pb, changed)
	}

	// 1st arrival: popBestWarm pops/re-scores at most MaxRescoreSteps = 4 old-epoch
	// offers (workers 0, 1, 2, 3 -> each sinks to bottom with score >= 7500, Epoch=2).
	// When worker 4 surfaces at the top (still Epoch=1, score 1925), the rescore budget
	// (4) is exhausted, so worker 4 is dispatched immediately rather than re-scoring
	// the entire heap!
	d1 := p.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 256})
	if d1.Rejected || !d1.IsWarm || d1.WorkerID != 4 {
		t.Fatalf("1st arrival after swap: got %+v, want warm worker 4 (proving MaxRescoreSteps=4 bound)", d1)
	}

	// 2nd arrival: worker 5 (still Epoch=1, score 4000) is now at the top ahead of
	// the re-scored >= 7500 workers; it gets re-scored to 1600 (Epoch=2) in 1 step
	// and is dispatched as the true Burst-Spread optimum!
	d2 := p.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 256})
	if d2.Rejected || !d2.IsWarm || d2.WorkerID != 5 {
		t.Fatalf("2nd arrival after swap: got %+v, want warm worker 5 (lazy convergence)", d2)
	}
}

func TestPlayerWarmSpilloverPreservesOfferAndColdPackAtLowLoad(t *testing.T) {
	// 1) SpilloverLoadThresh preservation & reactive cold spillover.
	p := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         2,
		Shards:          4,
		InitialPlaybook: scheduler.PlaybookBurstSpread, // SpilloverLoadThresh = 4, PackAtLowLoad = false
		Seed:            42,
	})
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 2048, Load: 4}) // at spillover thresh!
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 2048, Load: 0})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 7, WorkerEpoch: 0, TimestampNs: 1})
	// Re-assert worker 0 at Load=4 (>= SpilloverLoadThresh=4).
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 2048, Load: 4})

	// Arrival must skip overloaded warm worker 0 and spill to cold placement (worker 1 fits and has lower score).
	dSpill := p.OnArrival(scheduler.Request{FnID: 7, MemReqMB: 512})
	if dSpill.Rejected || dSpill.IsWarm {
		t.Fatalf("expected cold spillover when warm worker 0 is at SpilloverLoadThresh=4, got %+v", dSpill)
	}

	// Once worker 0's load drops below 4, its stashed warm offer MUST still be intact!
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 2048, Load: 1})
	dReuse := p.OnArrival(scheduler.Request{FnID: 7, MemReqMB: 512})
	if dReuse.Rejected || !dReuse.IsWarm || dReuse.WorkerID != 0 {
		t.Fatalf("expected preserved warm offer on worker 0 after load dropped, got %+v", dReuse)
	}

	// 2) PackAtLowLoad == true (Balanced: Thresh=8 -> lowLoadCutoff=4) vs false (Memory-Tight):
	// Two workers, both low load (Load=0):
	//   worker 0: 50% used RAM (2048 free / 4096 total)
	//   worker 1: 0% used RAM  (4096 free / 4096 total)
	// Balanced (PackAtLowLoad=true) with ColdK=2 inspects both workers -> must pack onto worker 0!
	pPack := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         2,
		Shards:          4,
		InitialPlaybook: scheduler.PlaybookBalanced,
		Seed:            42,
	})
	pPack.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 2048, Load: 0})
	pPack.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 0})
	dPack := pPack.OnArrival(scheduler.Request{FnID: 99, MemReqMB: 512})
	if dPack.Rejected || dPack.IsWarm || dPack.WorkerID != 0 {
		t.Fatalf("PackAtLowLoad=true should pack onto partially-used worker 0, got %+v", dPack)
	}

	// Memory-Tight (PackAtLowLoad=false) with ColdK=2 inspects both workers -> must pick emptier worker 1!
	pSpread := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         2,
		Shards:          4,
		InitialPlaybook: scheduler.PlaybookMemoryTight,
		Seed:            42,
	})
	pSpread.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 4096, FreeRAMMB: 2048, Load: 0})
	pSpread.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 1, TotalRAMMB: 4096, FreeRAMMB: 4096, Load: 0})
	dSpread := pSpread.OnArrival(scheduler.Request{FnID: 99, MemReqMB: 512})
	if dSpread.Rejected || dSpread.IsWarm || dSpread.WorkerID != 1 {
		t.Fatalf("PackAtLowLoad=false should pick emptier worker 1, got %+v", dSpread)
	}
}

func TestPlayerScoreboardDriftBounding(t *testing.T) {
	p := scheduler.NewFaaSTQStatic(1, 42)
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 1024, FreeRAMMB: 1024, Load: 0})

	// Two 512 MB cold dispatches fill 1024 MB -> FreeRAMMB=0, Load=2.
	for i := uint32(1); i <= 2; i++ {
		if dec := p.OnArrival(scheduler.Request{FnID: i, MemReqMB: 512}); dec.Rejected {
			t.Fatalf("cold dispatch %d unexpectedly rejected: %+v", i, dec)
		}
	}
	// Third 512 MB cold dispatch must reject (0 MB free).
	if dec := p.OnArrival(scheduler.Request{FnID: 3, MemReqMB: 512}); !dec.Rejected {
		t.Fatalf("expected RejectInsufficientRAM at 0 MB free, got %+v", dec)
	}

	// OFFER decrements Load 2 -> 1 (saturates at 0 on excess OFFERs).
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 1, WorkerEpoch: 0, TimestampNs: 10})
	ws, _ := p.WorkerSnapshot(0)
	if ws.Load != 1 {
		t.Fatalf("Load after 1 OFFER = %d, want 1", ws.Load)
	}

	// EVICT credits MemMB (clamped at TotalRAMMB) immediately enabling a new cold start.
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 0, FnID: 1, MemMB: 512})
	ws, _ = p.WorkerSnapshot(0)
	if ws.FreeRAMMB != 512 {
		t.Fatalf("FreeRAMMB after EVICT(512) = %d, want 512", ws.FreeRAMMB)
	}
	if dec := p.OnArrival(scheduler.Request{FnID: 3, MemReqMB: 512}); dec.Rejected || dec.IsWarm {
		t.Fatalf("expected cold dispatch to succeed after EVICT credited 512 MB, got %+v", dec)
	}

	// Over-crediting EVICT clamps safely at TotalRAMMB=1024.
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerID: 0, FnID: 2, MemMB: 4096})
	ws, _ = p.WorkerSnapshot(0)
	if ws.FreeRAMMB != 1024 {
		t.Fatalf("FreeRAMMB after over-credit EVICT = %d, want clamped 1024", ws.FreeRAMMB)
	}
}

func TestPlayerCrossShardCASNeverDoubleSpendsRAM(t *testing.T) {
	// 4 workers × 1024 MB = 4096 MB total cluster RAM.
	// With 256 MB requests, at most 4096 / 256 = 16 cold dispatches can EVER succeed
	// concurrently across all shards without a single double-spend!
	const (
		workers    uint32 = 4
		ramPerW    uint64 = 1024
		reqMB      uint32 = 256
		maxAllowed        = int(workers) * int(ramPerW/uint64(reqMB)) // 16
		goroutines        = 16
		perG              = 10
	)

	p := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         workers,
		Shards:          16,
		InitialPlaybook: scheduler.PlaybookBurstSpread, // ColdK=4 inspects all 4 workers
		Seed:            2026,
	})
	seedWorkerStatus(p, workers, ramPerW, ramPerW, 0)

	var accepted atomic.Int64
	var perWorker [workers]atomic.Int64
	start := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			defer wg.Done()
			<-start
			for i := 0; i < perG; i++ {
				// Distinct fnIDs hit distinct shards concurrently.
				fnID := uint32(gid*100 + i)
				dec := p.OnArrival(scheduler.Request{FnID: fnID, MemReqMB: reqMB})
				if !dec.Rejected {
					accepted.Add(1)
					perWorker[dec.WorkerID].Add(1)
				}
			}
		}(g)
	}
	close(start)
	wg.Wait()

	if got := int(accepted.Load()); got > maxAllowed {
		t.Fatalf("RAM double-spent! accepted %d cold dispatches > max %d", got, maxAllowed)
	}
	for w := uint32(0); w < workers; w++ {
		used := uint64(perWorker[w].Load()) * uint64(reqMB)
		if used > ramPerW {
			t.Fatalf("worker %d double-spent RAM: %d MB > %d MB", w, used, ramPerW)
		}
		ws, _ := p.WorkerSnapshot(w)
		if ws.FreeRAMMB+used != ramPerW {
			t.Fatalf("worker %d RAM accounting drift: FreeRAMMB=%d + used=%d != %d", w, ws.FreeRAMMB, used, ramPerW)
		}
	}
}

func TestPlayerConcurrentRaceStress(t *testing.T) {
	const (
		workers    uint32 = 16
		goroutines        = 8
		iters             = 200
	)
	p := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         workers,
		Shards:          16,
		InitialPlaybook: scheduler.PlaybookBalanced,
		Seed:            31415,
	})
	seedWorkerStatus(p, workers, 4096, 4096, 0)

	var wg sync.WaitGroup
	wg.Add(goroutines + 1)

	// Background Coach swapping playbooks concurrently with hot-path arrivals.
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			p.Playbooks().Swap(scheduler.PlaybookID(i % scheduler.NumPlaybooks))
			_ = p.ClusterAvgRAMUsage()
		}
	}()

	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				fnID := uint32((gid*17 + i) % 32)
				wID := uint32((gid + i) % int(workers))

				dec := p.OnArrival(scheduler.Request{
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
					ws, _ := p.WorkerSnapshot(wID)
					p.OnWorkerOffer(scheduler.OfferEvent{
						WorkerID:    wID,
						FnID:        fnID,
						WorkerEpoch: ws.Epoch,
						TimestampNs: int64(i),
					})
				}
				if i%3 == 0 {
					ws, _ := p.WorkerSnapshot(wID)
					p.OnWorkerEvict(scheduler.EvictEvent{
						WorkerEpoch: ws.Epoch,
						EvictSeq:    uint64(i + 1),
						WorkerID:    wID,
						FnID:        fnID,
						MemMB:       256,
					})
				}
				if i%15 == 0 {
					p.OnWorkerStatus(scheduler.WorkerStatus{
						WorkerID:    wID,
						TotalRAMMB:  4096,
						FreeRAMMB:   2048,
						TimestampNs: int64(i),
						EvictSeq:    uint64(i + 1),
						Load:        uint32(i % 4),
					})
				}
				if i%50 == 49 && gid == 0 {
					p.BumpWorkerEpoch(wID)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestPlayerStaleOfferAndEvictEpochValidation(t *testing.T) {
	p := scheduler.NewFaaSTQStatic(1, 42)
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 1024, FreeRAMMB: 0, Load: 0})

	// Epoch 0: worker 0 advertises 1 warm sandbox of fn 10.
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: 0, TimestampNs: 1})

	// Worker reconnects -> Epoch 1 with Load=2, FreeRAMMB=0.
	ep1 := p.BumpWorkerEpoch(0)
	if ep1 != 1 {
		t.Fatalf("BumpWorkerEpoch = %d, want 1", ep1)
	}
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 1024, FreeRAMMB: 0, Load: 2})

	// Stale Epoch-0 OFFER MUST NOT decrement Epoch-1 Load!
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: 0, TimestampNs: 2})
	ws, _ := p.WorkerSnapshot(0)
	if ws.Load != 2 {
		t.Fatalf("stale Epoch-0 OFFER decremented Epoch-1 Load to %d, want 2", ws.Load)
	}

	// Epoch-1 OFFER decrements Load 2 -> 1 and registers 1 warm offer for fn 10.
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: ep1, TimestampNs: 3})
	ws, _ = p.WorkerSnapshot(0)
	if ws.Load != 1 {
		t.Fatalf("Epoch-1 OFFER Load = %d, want 1", ws.Load)
	}

	// Stale Epoch-0 EVICT MUST NOT credit RAM or decrement Epoch-1's idle count!
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerEpoch: 0, WorkerID: 0, FnID: 10, MemMB: 512})
	ws, _ = p.WorkerSnapshot(0)
	if ws.FreeRAMMB != 0 {
		t.Fatalf("stale Epoch-0 EVICT credited RAM to %d, want 0", ws.FreeRAMMB)
	}

	// Epoch-1's warm offer MUST still be intact and reusable (and stale Epoch-0
	// heap entry is lazily discarded without decrementing Epoch-1's idle count).
	dec := p.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 256})
	if dec.Rejected || !dec.IsWarm || dec.WorkerID != 0 {
		t.Fatalf("expected Epoch-1 warm offer to survive stale Epoch-0 EVICT, got %+v", dec)
	}

	// After consuming Epoch-1's single offer, no further warm offer remains.
	dec2 := p.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 256})
	if !dec2.Rejected {
		t.Fatalf("expected no remaining warm offers after consuming Epoch-1 offer, got %+v", dec2)
	}
}

func TestPlayerEpochScopedIdleCountResetsAcrossEpochChange(t *testing.T) {
	p := scheduler.NewFaaSTQStatic(1, 42)
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 1024, FreeRAMMB: 0, Load: 0})

	// Epoch 0: 2 warm offers for fn 10.
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: 0, TimestampNs: 1})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: 0, TimestampNs: 2})

	// BumpWorkerEpoch (no shard scan!) -> Epoch 1.
	ep1 := p.BumpWorkerEpoch(0)

	// Epoch 1: 1 new warm offer for fn 10 (idleCount MUST reset to 1, NOT 3).
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: ep1, TimestampNs: 3})

	// Epoch 1: evict that 1 sandbox -> idleCount MUST drop to 0 (NOT 2).
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerEpoch: ep1, WorkerID: 0, FnID: 10, MemMB: 0})

	// Arrival MUST NOT falsely dispatch a warm hit to the evicted Epoch-1 sandbox!
	if dec := p.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 256}); !dec.Rejected {
		t.Fatalf("expected rejection after evicting sole Epoch-1 sandbox, got %+v", dec)
	}

	// Repeat after MarkWorkerDead + revive -> Epoch 2.
	ep2 := p.MarkWorkerDead(0)
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 0, TotalRAMMB: 1024, FreeRAMMB: 0, Load: 0})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: ep2, TimestampNs: 4})
	p.OnWorkerEvict(scheduler.EvictEvent{WorkerEpoch: ep2, WorkerID: 0, FnID: 10, MemMB: 0})
	if dec := p.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 256}); !dec.Rejected {
		t.Fatalf("expected rejection after MarkWorkerDead + Epoch-2 evict, got %+v", dec)
	}
}

func TestPlayerCausalOrderingStatusAndEvictNoDoubleCredit(t *testing.T) {
	p := scheduler.NewFaaSTQStatic(1, 42)
	// Worker 0 starts full (0 MB free) with 1 warm offer for fn 10 (512 MB).
	p.OnWorkerStatus(scheduler.WorkerStatus{
		WorkerID:    0,
		TotalRAMMB:  1024,
		FreeRAMMB:   0,
		TimestampNs: 100,
		EvictSeq:    0,
		Load:        0,
	})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 0, FnID: 10, WorkerEpoch: 0, TimestampNs: 101})

	// Worker evicts fn 10 (512 MB, EvictSeq=1), and STATUS(Free=512, EvictSeq=1)
	// arrives BEFORE EVICT(MemMB=512, EvictSeq=1).
	p.OnWorkerStatus(scheduler.WorkerStatus{
		WorkerID:    0,
		TotalRAMMB:  1024,
		FreeRAMMB:   512,
		TimestampNs: 200,
		EvictSeq:    1,
		Load:        0,
	})
	p.OnWorkerEvict(scheduler.EvictEvent{
		WorkerEpoch: 0,
		EvictSeq:    1,
		WorkerID:    0,
		FnID:        10,
		MemMB:       512,
	})

	// Reclaimed RAM MUST NOT be double-credited (FreeRAMMB stays 512, not 1024).
	ws, _ := p.WorkerSnapshot(0)
	if ws.FreeRAMMB != 512 {
		t.Fatalf("FreeRAMMB = %d after causally superseded EVICT, want 512 (no double-credit)", ws.FreeRAMMB)
	}

	// Hard RAM guardrail MUST reject a 1024 MB cold request.
	if dec := p.OnArrival(scheduler.Request{FnID: 99, MemReqMB: 1024}); !dec.Rejected || dec.Reason != scheduler.RejectInsufficientRAM {
		t.Fatalf("expected RejectInsufficientRAM for 1024 MB request when FreeRAMMB=512, got %+v", dec)
	}

	// Even though RAM credit was skipped, fn 10's idle warm offer MUST still be invalidated!
	decFn10 := p.OnArrival(scheduler.Request{FnID: 10, MemReqMB: 512})
	if decFn10.Rejected || decFn10.IsWarm {
		t.Fatalf("expected fn 10 idle offer to be invalidated (cold placement using 512 MB), got %+v", decFn10)
	}

	// Stale out-of-order STATUS (older TimestampNs / EvictSeq) must not clobber newer state.
	p.OnWorkerStatus(scheduler.WorkerStatus{
		WorkerID:    0,
		TotalRAMMB:  1024,
		FreeRAMMB:   1024,
		TimestampNs: 150,
		EvictSeq:    0,
		Load:        0,
	})
	ws, _ = p.WorkerSnapshot(0)
	if ws.FreeRAMMB != 0 {
		t.Fatalf("stale STATUS overwrote FreeRAMMB to %d, want 0", ws.FreeRAMMB)
	}
}

func TestPlayerSharedRescoreBudgetAcrossOverloadedBranch(t *testing.T) {
	// Start in Memory-Tight (Epoch 1, CPU=3, RAM=10, Thresh=8).
	p := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         6,
		Shards:          4,
		InitialPlaybook: scheduler.PlaybookMemoryTight,
		Seed:            123,
	})

	// Workers 0, 1: inserted at Epoch 2 later (already current PlaybookEpoch),
	// overloaded (Load=4 >= Burst-Spread Thresh=4), very low initial scores so
	// they sit at the very top of the heap and consume 2 rescoreSteps via the
	// overloaded-offer branch.
	// Workers 2, 3, 4: inserted at Epoch 1 (stale), NOT overloaded (Load=3 < 4),
	// low Memory-Tight RAM usage -> low Epoch-1 scores, high Burst-Spread scores (>= 7500).
	// Worker 5: inserted at Epoch 1, Load=0, 40% RAM -> Memory-Tight score 4000,
	// Burst-Spread score 1600 (true optimum).
	for w := uint32(2); w <= 4; w++ {
		freeRAM := uint64(10000 - (w-1)*200)
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: freeRAM, Load: 3})
		p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: w, FnID: 1, WorkerEpoch: 0, TimestampNs: int64(w)})
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: freeRAM, Load: 3})
	}
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 5, TotalRAMMB: 10000, FreeRAMMB: 6000, Load: 0})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 5, FnID: 1, WorkerEpoch: 0, TimestampNs: 5})
	p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 5, TotalRAMMB: 10000, FreeRAMMB: 6000, Load: 0})

	// Swap to Burst-Spread (Epoch 2, CPU=10, RAM=4, Thresh=4).
	pb, changed := p.Playbooks().Swap(scheduler.PlaybookBurstSpread)
	if !changed || pb.Epoch != 2 {
		t.Fatalf("expected Burst-Spread Epoch 2, got pb=%+v changed=%v", pb, changed)
	}

	// Now push workers 0 and 1 at Epoch 2 with Score=0 (Load=0, Free=10000), then
	// raise their Load to 4 (overloaded under Burst-Spread) so popBestWarm pops
	// them FIRST, hits the overloaded-offer branch, and consumes 2 of the 4
	// shared rescoreSteps!
	for w := uint32(0); w <= 1; w++ {
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: 10000, Load: 0})
		p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: w, FnID: 1, WorkerEpoch: 0, TimestampNs: int64(10 + w)})
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: 10000, Load: 4})
	}

	// 1st arrival:
	// - Workers 0 & 1 are overloaded -> stashed and re-scored (rescoreSteps = 2).
	// - Workers 2 & 3 have PlaybookEpoch=1 -> re-scored and sunk (rescoreSteps = 4).
	// - Worker 4 surfaces with PlaybookEpoch=1: shared rescoreSteps == 4 is exhausted,
	//   so worker 4 is dispatched immediately rather than re-scoring past 4 steps!
	d1 := p.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 256})
	if d1.Rejected || !d1.IsWarm || d1.WorkerID != 4 {
		t.Fatalf("1st arrival: got %+v, want warm worker 4 (2 overloaded + 2 stale = 4 shared rescoreSteps)", d1)
	}

	// Also verify that when rescoreSteps is already exhausted (4), an overloaded
	// stale-epoch offer is preserved verbatim (neither re-scored nor Epoch-bumped).
	p2 := scheduler.NewFaaSTQScheduler(scheduler.PlayerConfig{
		Workers:         6,
		Shards:          4,
		InitialPlaybook: scheduler.PlaybookMemoryTight,
		Seed:            124,
	})
	for w := uint32(0); w < 5; w++ {
		freeRAM := uint64(10000 - w*200)
		p2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: freeRAM, Load: 4})
		p2.OnWorkerOffer(scheduler.OfferEvent{WorkerID: w, FnID: 2, WorkerEpoch: 0, TimestampNs: int64(w)})
		p2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 10000, FreeRAMMB: freeRAM, Load: 4})
	}
	p2.Playbooks().Swap(scheduler.PlaybookBurstSpread) // Epoch 2, Thresh=4

	// Insert worker 5 at Epoch 2 with Score=5000 (Load=2, Free=10000), then
	// overload it (Load=4) so arrival 1 cannot dispatch it either.
	p2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 5, TotalRAMMB: 10000, FreeRAMMB: 10000, Load: 2})
	p2.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 5, FnID: 2, WorkerEpoch: 0, TimestampNs: 5})
	p2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 5, TotalRAMMB: 10000, FreeRAMMB: 10000, Load: 4})

	// Arrival 1: workers 0..3 exhaust all 4 rescoreSteps and sink to >=10000 (Epoch 2).
	// Worker 4 (Epoch 1, score ~2300, Load=4) hits the overloaded branch with budget
	// exhausted -> preserved verbatim (NOT re-scored to 10320 / Epoch 2!).
	_ = p2.OnArrival(scheduler.Request{FnID: 2, MemReqMB: 256})

	// Now make BOTH worker 4 and worker 5 uncongested (Load=0).
	// If worker 4 had been wrongly re-scored to 10320 (Epoch 2), worker 5 (5000, Epoch 2)
	// would win; because worker 4 kept its pre-exhaustion score (~2300, Epoch 1), it
	// surfaces first, re-scores to 320 (Epoch 2), and wins!
	p2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 4, TotalRAMMB: 10000, FreeRAMMB: 9200, Load: 0})
	p2.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: 5, TotalRAMMB: 10000, FreeRAMMB: 10000, Load: 0})
	dPreserved := p2.OnArrival(scheduler.Request{FnID: 2, MemReqMB: 256})
	if dPreserved.Rejected || !dPreserved.IsWarm || dPreserved.WorkerID != 4 {
		t.Fatalf("expected preserved overloaded worker 4 (not re-scored past budget) to win over worker 5, got %+v", dPreserved)
	}
}

var benchDecisionSink scheduler.Decision

func BenchmarkPlayerOnArrivalWarmHit(b *testing.B) {
	p := scheduler.NewFaaSTQStatic(64, 42)
	for w := uint32(0); w < 64; w++ {
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 8192, FreeRAMMB: 4096, Load: 1})
	}
	req := scheduler.Request{FnID: 7, MemReqMB: 256}
	// Pre-populate queue capacity so warm offers never grow the slice during benchmark.
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 3, FnID: 7, WorkerEpoch: 0, TimestampNs: 1})
	p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 5, FnID: 7, WorkerEpoch: 0, TimestampNs: 2})
	p.OnArrival(req)
	p.OnArrival(req)

	b.ReportAllocs()
	b.ResetTimer()
	var dec scheduler.Decision
	for i := 0; i < b.N; i++ {
		p.OnWorkerOffer(scheduler.OfferEvent{WorkerID: 3, FnID: 7, WorkerEpoch: 0, TimestampNs: int64(i)})
		dec = p.OnArrival(req)
	}
	benchDecisionSink = dec
}

func BenchmarkPlayerOnArrivalColdPowerOfK(b *testing.B) {
	p := scheduler.NewFaaSTQStatic(100, 42)
	for w := uint32(0); w < 100; w++ {
		p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 1024 * 1024, FreeRAMMB: 1024 * 1024, Load: 0})
	}
	req := scheduler.Request{FnID: 12345, MemReqMB: 1}
	b.ReportAllocs()
	b.ResetTimer()
	var dec scheduler.Decision
	for i := 0; i < b.N; i++ {
		dec = p.OnArrival(req)
		if i&1023 == 1023 {
			// Periodically top up free RAM without allocating so cold Power-of-k stays active.
			w := dec.WorkerID
			p.OnWorkerStatus(scheduler.WorkerStatus{WorkerID: w, TotalRAMMB: 1024 * 1024, FreeRAMMB: 1024 * 1024, Load: 0})
		}
	}
	benchDecisionSink = dec
}
