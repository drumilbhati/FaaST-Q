package sim

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"faastq/pkg/scheduler"
)

func TestSnapMemoryTier(t *testing.T) {
	cases := []struct {
		in   float64
		want uint32
	}{
		{math.NaN(), 128},
		{math.Inf(-1), 128},
		{-50, 128},
		{0, 128},
		{95, 128},
		{128, 128},
		{191.9, 128},
		{192.0, 256}, // exact midpoint breaks upward
		{256, 256},
		{383.9, 256},
		{384.0, 512},
		{673, 512},
		{768.0, 1024},
		{1535.9, 1024},
		{1536.0, 2048},
		{2048, 2048},
		{8192, 2048},
		{math.Inf(1), 2048},
	}
	for _, tc := range cases {
		if got := SnapMemoryTier(tc.in); got != tc.want {
			t.Errorf("SnapMemoryTier(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestParseAzure2019MemoryDist(t *testing.T) {
	raw := strings.Join([]string{
		"HashOwner,HashApp,SampleCount,AverageAllocatedMb,AverageAllocatedMb_pct1",
		"o1,a1,100,108,100",   // -> 128
		"o1,a2,100,322,200",   // -> 256
		"o1,a3,100,673,500",   // -> 512
		"o1,a4,100,1024,900",  // -> 1024
		"o1,a5,100,1900,1800", // -> 2048
		"o1,bad1,100,-10,0",   // skipped
		"o1,bad2,100,NaN,0",   // skipped
		"o1,bad3,100,notnum,0",
	}, "\n")

	dist, err := ParseAzure2019MemoryDist(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("ParseAzure2019MemoryDist: %v", err)
	}
	if dist.TotalSamples() != 5 {
		t.Fatalf("TotalSamples = %d, want 5", dist.TotalSamples())
	}
	wantWeights := [5]uint64{1, 1, 1, 1, 1}
	if got := dist.TierWeights(); got != wantWeights {
		t.Fatalf("TierWeights = %v, want %v", got, wantWeights)
	}

	// Deterministic sampling for identical seeds.
	r1, r2 := newSeededRNG(99), newSeededRNG(99)
	for i := 0; i < 32; i++ {
		if a, b := dist.Sample(r1), dist.Sample(r2); a != b {
			t.Fatalf("sample %d mismatch: %d != %d", i, a, b)
		}
	}
}

func TestParseAzure2021OpenLoopAndSorting(t *testing.T) {
	// Intentionally unsorted by t_arr = end_timestamp - duration, with corrupt rows
	// and identical func hash across two distinct apps.
	raw := strings.Join([]string{
		"app,func,end_timestamp,duration",
		"appA,fn1,10.500,0.500", // t_arr = 10.0
		"appA,fn1,5.200,0.200",  // t_arr = 5.0 (earliest -> shifted to 0.0)
		"appB,fn1,6.100,0.100",  // t_arr = 6.0 (distinct app -> distinct FnID)
		"appA,fn2,1.000,2.500",  // corrupt: t_arr = -1.5 -> dropped
		"appA,fn3,8.000,0.000",  // corrupt: duration <= 0 -> dropped
		"appA,fn4,8.000,-1.0",   // corrupt: duration < 0 -> dropped
		"appA,,8.000,0.100",     // corrupt: empty func -> dropped
		"appC,fn1,bad,0.100",    // corrupt: parse float -> dropped
	}, "\n")

	tr1, err := ParseAzure2021(strings.NewReader(raw), nil, AzureTraceOptions{MemSeed: 7})
	if err != nil {
		t.Fatalf("ParseAzure2021: %v", err)
	}
	if tr1.DroppedRows != 5 {
		t.Fatalf("DroppedRows = %d, want 5", tr1.DroppedRows)
	}
	if len(tr1.Requests) != 3 {
		t.Fatalf("len(Requests) = %d, want 3", len(tr1.Requests))
	}
	if tr1.UniqueFunctions != 2 {
		t.Fatalf("UniqueFunctions = %d, want 2 (same func across distinct apps)", tr1.UniqueFunctions)
	}

	// Verify shifted chronological order: 0s, 1s, 5s.
	wantArrNs := []int64{0, int64(time.Second), int64(5 * time.Second)}
	wantDur := []time.Duration{200 * time.Millisecond, 100 * time.Millisecond, 500 * time.Millisecond}
	for i := range tr1.Requests {
		if tr1.Requests[i].ArrivalNs != wantArrNs[i] {
			t.Errorf("req[%d].ArrivalNs = %d, want %d", i, tr1.Requests[i].ArrivalNs, wantArrNs[i])
		}
		if tr1.Requests[i].ExecDuration != wantDur[i] {
			t.Errorf("req[%d].ExecDuration = %v, want %v", i, tr1.Requests[i].ExecDuration, wantDur[i])
		}
	}
	if tr1.Requests[0].FnID != tr1.Requests[2].FnID {
		t.Errorf("same (appA, fn1) mapped to different FnIDs: %d vs %d", tr1.Requests[0].FnID, tr1.Requests[2].FnID)
	}
	if tr1.Requests[0].FnID == tr1.Requests[1].FnID {
		t.Errorf("distinct apps with same func name collided on FnID %d", tr1.Requests[0].FnID)
	}

	// Deterministic replay check.
	tr2, err := ParseAzure2021(strings.NewReader(raw), nil, AzureTraceOptions{MemSeed: 7})
	if err != nil {
		t.Fatalf("ParseAzure2021 second pass: %v", err)
	}
	if !reflect.DeepEqual(tr1, tr2) {
		t.Fatalf("ParseAzure2021 not deterministic across identical inputs")
	}

	// Window filter [5.5s, 10.5s) should keep only t_arr=6.0 and t_arr=10.0, shifted to 0s and 4s.
	trWin, err := ParseAzure2021(strings.NewReader(raw), nil, AzureTraceOptions{
		WindowStartSec:    5.5,
		WindowDurationSec: 5.0,
		MemSeed:           7,
	})
	if err != nil {
		t.Fatalf("ParseAzure2021 windowed: %v", err)
	}
	if len(trWin.Requests) != 2 {
		t.Fatalf("windowed len(Requests) = %d, want 2", len(trWin.Requests))
	}
	if trWin.Requests[0].ArrivalNs != 0 || trWin.Requests[1].ArrivalNs != int64(4*time.Second) {
		t.Fatalf("windowed arrivals = [%d, %d], want [0, 4s]", trWin.Requests[0].ArrivalNs, trWin.Requests[1].ArrivalNs)
	}
}

// TestOpenLoopInvarianceUnder10xSlowdown verifies the Issue #4 PR merge criterion:
// request arrival timestamps in simulation remain bit-for-bit invariant under
// 10x worker slowdown (zero coordinated omission), while p99 latency reflects
// the true queueing delay honestly.
func TestOpenLoopInvarianceUnder10xSlowdown(t *testing.T) {
	baseTrace, err := GenerateZipfTrace(ZipfConfig{
		NumFunctions:    8,
		NumRequests:     300,
		ArrivalRateRPS:  25.0,
		MinExecDuration: 15 * time.Millisecond,
		MaxExecDuration: 25 * time.Millisecond,
		Seed:            1234,
	})
	if err != nil {
		t.Fatalf("GenerateZipfTrace: %v", err)
	}

	runWithFactor := func(execMultiplier time.Duration) ([]int64, Report) {
		var observedArrivals []int64
		collector := NewMetricsCollector(0)
		sched := newMockScheduler(0, 1.0, false)
		eng, err := NewEngine(Config{
			Workers:     1,
			WorkerRAMMB: 16384,
			WorkerCPUs:  4, // 1x utilization ~0.5/4 (unsaturated); 10x utilization ~5/4 (queueing backlog)
			BaseTTL:     30 * time.Second,
			ColdBootFn:  func(uint32) time.Duration { return 10 * time.Millisecond },
			Seed:        42,
			OnOutcome:   collector.RecordOutcome,
			OnEvent: func(ev Event) {
				if ev.Kind == EventArrival {
					observedArrivals = append(observedArrivals, ev.TimeNs)
				}
			},
		}, sched)
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		for _, req := range baseTrace.Requests {
			req.ExecDuration *= execMultiplier
			eng.ScheduleArrival(req)
		}
		summary := eng.Run()
		rep := collector.Finalize(RunMetadata{Policy: "mock", Workers: 1, WorkerRAMMB: 16384}, summary)
		return observedArrivals, rep
	}

	arr1x, rep1x := runWithFactor(1)
	arr10x, rep10x := runWithFactor(10)

	if !reflect.DeepEqual(arr1x, arr10x) {
		t.Fatalf("open-loop violation: arrival timestamps changed under 10x worker slowdown")
	}
	if len(arr1x) != len(baseTrace.Requests) {
		t.Fatalf("observed %d arrivals, want %d", len(arr1x), len(baseTrace.Requests))
	}
	// Under 10x slowdown, open-loop arrivals continue unimpeded and build a real queue.
	if rep10x.LatencyP99Ms <= rep1x.LatencyP99Ms*10.0 {
		t.Fatalf("expected >10x p99 latency blowup under 10x worker slowdown (queueing); got 1x=%.2fms, 10x=%.2fms",
			rep1x.LatencyP99Ms, rep10x.LatencyP99Ms)
	}
}

func TestGenerateZipfTraceAndDeterminism(t *testing.T) {
	cfg := ZipfConfig{
		NumFunctions:   32,
		NumRequests:    2000,
		ArrivalRateRPS: 50,
		ZipfS:          1.3,
		Seed:           77,
	}
	tr1, err := GenerateZipfTrace(cfg)
	if err != nil {
		t.Fatalf("GenerateZipfTrace: %v", err)
	}
	tr2, err := GenerateZipfTrace(cfg)
	if err != nil {
		t.Fatalf("GenerateZipfTrace second run: %v", err)
	}
	if !reflect.DeepEqual(tr1, tr2) {
		t.Fatalf("GenerateZipfTrace not deterministic across identical seeds")
	}

	counts := make(map[uint32]int)
	for i, req := range tr1.Requests {
		if i > 0 && req.ArrivalNs < tr1.Requests[i-1].ArrivalNs {
			t.Fatalf("non-monotonic arrival at %d: %d < %d", i, req.ArrivalNs, tr1.Requests[i-1].ArrivalNs)
		}
		counts[req.FnID]++
	}
	// Zipf skew: rank-0 function must significantly outnumber rank-31 function.
	if counts[0] <= counts[31]*3 {
		t.Fatalf("expected strong Zipf skew: fn0=%d vs fn31=%d", counts[0], counts[31])
	}

	var sumMB uint64
	for _, m := range tr1.FnMemoryMB {
		sumMB += uint64(m)
	}
	if sumMB != tr1.WorkingSetMB {
		t.Fatalf("WorkingSetMB=%d != sum(FnMemoryMB)=%d", tr1.WorkingSetMB, sumMB)
	}
}

func TestGenerateRegimeTrace(t *testing.T) {
	phases := []RegimePhase{
		{Name: "steady", Duration: 20 * time.Second, StartRPS: 10},
		{Name: "rising", Duration: 20 * time.Second, StartRPS: 10, EndRPS: 60},
		{Name: "bursty", Duration: 10 * time.Second, StartRPS: 150},
	}
	tr, err := GenerateRegimeTrace(RegimeConfig{
		NumFunctions: 16,
		Phases:       phases,
		Seed:         101,
	})
	if err != nil {
		t.Fatalf("GenerateRegimeTrace: %v", err)
	}

	var steadyCnt, risingCnt, burstyCnt int
	t1 := int64(20 * time.Second)
	t2 := int64(40 * time.Second)
	for i, req := range tr.Requests {
		if i > 0 && req.ArrivalNs < tr.Requests[i-1].ArrivalNs {
			t.Fatalf("non-monotonic regime arrival at %d", i)
		}
		switch {
		case req.ArrivalNs < t1:
			steadyCnt++
		case req.ArrivalNs < t2:
			risingCnt++
		default:
			burstyCnt++
		}
	}
	steadyRPS := float64(steadyCnt) / 20.0
	risingRPS := float64(risingCnt) / 20.0
	burstyRPS := float64(burstyCnt) / 10.0
	if !(steadyRPS < risingRPS && risingRPS < burstyRPS) {
		t.Fatalf("expected steadyRPS < risingRPS < burstyRPS, got %.1f, %.1f, %.1f", steadyRPS, risingRPS, burstyRPS)
	}
}

func TestInjectFlashBurstAndOversubscription(t *testing.T) {
	tr := &Trace{
		Requests: []scheduler.Request{
			{ArrivalNs: int64(5 * time.Second)},
			{ArrivalNs: int64(10 * time.Second)},
			{ArrivalNs: int64(20 * time.Second)},
			{ArrivalNs: int64(30 * time.Second)},
			{ArrivalNs: int64(40 * time.Second)},
		},
	}
	// 10x burst over [10s, 30s]: 10s->10s, 20s->11s, 30s->12s; 5s and 40s untouched.
	if err := InjectFlashBurst(tr, int64(10*time.Second), int64(20*time.Second), 10.0); err != nil {
		t.Fatalf("InjectFlashBurst: %v", err)
	}
	want := []int64{
		int64(5 * time.Second),
		int64(10 * time.Second),
		int64(11 * time.Second),
		int64(12 * time.Second),
		int64(40 * time.Second),
	}
	for i, w := range want {
		if tr.Requests[i].ArrivalNs != w {
			t.Errorf("req[%d].ArrivalNs = %d, want %d", i, tr.Requests[i].ArrivalNs, w)
		}
	}

	ram, err := ComputeWorkerRAMMB(10000, 10, 2.0)
	if err != nil {
		t.Fatalf("ComputeWorkerRAMMB: %v", err)
	}
	if ram != 500 {
		t.Fatalf("ComputeWorkerRAMMB(10000, 10, 2.0) = %d, want 500", ram)
	}
}

func TestMetricsCollectorAndExports(t *testing.T) {
	mc := NewMetricsCollector(10 * time.Second)

	// Warmup arrival (< 10s): excluded from steady-state quantiles.
	mc.RecordOutcome(RequestOutcome{
		ArrivalNs:    int64(2 * time.Second),
		CompletionNs: int64(5 * time.Second),
		ExecDuration: 100 * time.Millisecond,
		ActualWarm:   false,
	})
	// Steady-state arrivals (>= 10s).
	mc.RecordOutcome(RequestOutcome{
		ArrivalNs:    int64(12 * time.Second),
		CompletionNs: int64(12*time.Second + 100*time.Millisecond),
		ExecDuration: 100 * time.Millisecond,
		ActualWarm:   true,
	})
	mc.RecordOutcome(RequestOutcome{
		ArrivalNs:    int64(15 * time.Second),
		CompletionNs: int64(15*time.Second + 500*time.Millisecond),
		ExecDuration: 100 * time.Millisecond,
		ActualWarm:   false,
	})
	mc.RecordOutcome(RequestOutcome{
		ArrivalNs:    int64(18 * time.Second),
		CompletionNs: int64(18 * time.Second),
		ExecDuration: 100 * time.Millisecond,
		Rejected:     true,
		RejectReason: scheduler.RejectInsufficientRAM,
	})

	mc.RecordDecisionLatency(1200)
	mc.RecordDecisionLatency(2400)
	mc.RecordDecisionLatency(4800)

	summary := RunSummary{
		TotalArrivals:   4,
		Dispatched:      3,
		Completed:       3,
		WarmHits:        1,
		ColdStarts:      2,
		Rejected:        1,
		OOMs:            0,
		ForcedEvictions: 1,
		TTLExpirations:  2,
		WastedMemMBSec:  100,
		BusyMemMBSec:    300,
		EMCR:            0.75,
		SimStartNs:      0,
		SimEndNs:        int64(20 * time.Second),
		EventsProcessed: 15,
		WorkerSummaries: []WorkerSummary{
			{WorkerID: 0, RequestsAssigned: 2, AvgRAMUtilization: 0.4},
			{WorkerID: 1, RequestsAssigned: 1, AvgRAMUtilization: 0.8},
		},
	}

	rep := mc.Finalize(RunMetadata{
		Policy:          "test-policy",
		Workload:        "unit",
		Seed:            42,
		Workers:         2,
		WorkerRAMMB:     1024,
		WorkerCPUs:      4,
		OversubRatio:    1.5,
		BurstMultiplier: 1.0,
		WorkingSetMB:    3072,
		UniqueFunctions: 4,
	}, summary)

	if rep.SteadyArrivals != 3 || rep.SteadyDispatched != 2 || rep.SteadyCompleted != 2 {
		t.Fatalf("unexpected steady counts: %+v", rep)
	}
	if rep.ColdStartRatePct != 50.0 {
		t.Fatalf("ColdStartRatePct = %.2f, want 50.0", rep.ColdStartRatePct)
	}
	if rep.LatencyP50Ms != 100.0 || rep.LatencyP99Ms != 500.0 {
		t.Fatalf("unexpected steady latencies: p50=%.2f p99=%.2f", rep.LatencyP50Ms, rep.LatencyP99Ms)
	}
	if rep.SlowdownP99 != 5.0 {
		t.Fatalf("SlowdownP99 = %.2f, want 5.0", rep.SlowdownP99)
	}
	if rep.DecisionP50Ns != 2400 || rep.DecisionP99Ns != 4800 {
		t.Fatalf("unexpected decision latency quantiles: p50=%d p99=%d", rep.DecisionP50Ns, rep.DecisionP99Ns)
	}
	if rep.CoachReward > 0 || rep.CoachReward < -1.0 {
		t.Fatalf("CoachReward %.4f out of [-1, 0]", rep.CoachReward)
	}
	if rep.RAMUtilCV <= 0 || rep.ReqCountCV <= 0 {
		t.Fatalf("expected positive CVs for imbalanced workers, got ram=%.4f req=%.4f", rep.RAMUtilCV, rep.ReqCountCV)
	}

	// JSON round-trip.
	var jbuf bytes.Buffer
	if err := rep.WriteJSON(&jbuf); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	var decoded Report
	if err := json.Unmarshal(jbuf.Bytes(), &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if decoded.Meta.Policy != "test-policy" || decoded.TotalArrivals != 4 {
		t.Fatalf("JSON round-trip mismatch: %+v", decoded)
	}

	// CSV export header + column count match.
	var cbuf bytes.Buffer
	if err := rep.WriteCSV(&cbuf, true); err != nil {
		t.Fatalf("WriteCSV: %v", err)
	}
	rows, err := csv.NewReader(&cbuf).ReadAll()
	if err != nil {
		t.Fatalf("csv.ReadAll: %v", err)
	}
	if len(rows) != 2 || len(rows[0]) != len(CSVHeaders()) || len(rows[1]) != len(CSVHeaders()) {
		t.Fatalf("unexpected CSV dimensions: rows=%d cols=%d want=%d", len(rows), len(rows[0]), len(CSVHeaders()))
	}
}

// TestRealAzureDatasetEndToEnd exercises the real downloaded Azure 2021 + 2019
// datasets under ../../data/azure/ when present locally (skipping cleanly on
// clean CI checkouts without downloaded archives).
func TestRealAzureDatasetEndToEnd(t *testing.T) {
	tracePath := filepath.Join("..", "..", "data", "azure", "AzureFunctionsInvocationTraceForTwoWeeksJan2021.txt")
	memDir := filepath.Join("..", "..", "data", "azure", "dataset2019")
	if _, err := os.Stat(tracePath); err != nil {
		t.Skipf("real Azure 2021 trace not present at %s (run scripts/download_azure_traces.sh): %v", tracePath, err)
	}
	if _, err := os.Stat(memDir); err != nil {
		t.Skipf("real Azure 2019 memory dir not present at %s (run scripts/download_azure_traces.sh): %v", memDir, err)
	}

	dist, err := LoadAzure2019MemoryDist(memDir)
	if err != nil {
		t.Fatalf("LoadAzure2019MemoryDist: %v", err)
	}
	if dist.TotalSamples() < 10000 {
		t.Fatalf("expected >= 10000 real 2019 memory samples, got %d", dist.TotalSamples())
	}

	runSlice := func() Report {
		tr, err := LoadAzure2021(tracePath, dist, AzureTraceOptions{
			WindowStartSec:    0,
			WindowDurationSec: 300, // 5-minute real Azure slice
			MemSeed:           2026,
		})
		if err != nil {
			t.Fatalf("LoadAzure2021: %v", err)
		}
		if len(tr.Requests) == 0 || tr.UniqueFunctions == 0 || tr.WorkingSetMB == 0 {
			t.Fatalf("unexpected empty real trace slice: %+v", tr)
		}
		for i := 1; i < len(tr.Requests); i++ {
			if tr.Requests[i].ArrivalNs < tr.Requests[i-1].ArrivalNs {
				t.Fatalf("real Azure trace not sorted at index %d", i)
			}
		}

		ramMB, err := ComputeWorkerRAMMB(tr.WorkingSetMB, 10, 1.5)
		if err != nil {
			t.Fatalf("ComputeWorkerRAMMB: %v", err)
		}
		collector := NewMetricsCollector(30 * time.Second)
		sched := newMockScheduler(0, 1.0, false)
		eng, err := NewEngine(Config{
			Workers:        10,
			WorkerRAMMB:    ramMB,
			WorkerCPUs:     4,
			StatusInterval: time.Second,
			Seed:           42,
			OnOutcome:      collector.RecordOutcome,
		}, sched)
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		tr.ScheduleAll(eng)
		summary := eng.Run()
		return collector.Finalize(RunMetadata{
			Policy:           "mock",
			Workload:         "azure2021-5m",
			Seed:             42,
			Workers:          10,
			WorkerRAMMB:      ramMB,
			WorkerCPUs:       4,
			OversubRatio:     1.5,
			BurstMultiplier:  1.0,
			WorkingSetMB:     tr.WorkingSetMB,
			UniqueFunctions:  tr.UniqueFunctions,
			DroppedTraceRows: tr.DroppedRows,
		}, summary)
	}

	rep1 := runSlice()
	rep2 := runSlice()
	if !reflect.DeepEqual(rep1, rep2) {
		t.Fatalf("real Azure slice replay not bit-for-bit deterministic:\nrep1=%+v\nrep2=%+v", rep1, rep2)
	}
	t.Logf("real Azure 5m slice: arrivals=%d uniqueFns=%d wsMB=%d workerRAM=%dMB cold=%.1f%% p99=%.1fms ooms=%d",
		rep1.TotalArrivals, rep1.Meta.UniqueFunctions, rep1.Meta.WorkingSetMB,
		rep1.Meta.WorkerRAMMB, rep1.ColdStartRatePct, rep1.LatencyP99Ms, rep1.OOMs)
}

type failAfterHeaderReader struct {
	prefix string
	sent   bool
	err    error
}

func (f *failAfterHeaderReader) Read(p []byte) (int, error) {
	if !f.sent {
		f.sent = true
		n := copy(p, f.prefix)
		return n, nil
	}
	return 0, f.err
}

func TestParseAzureReadersPropagateIOError(t *testing.T) {
	ioErr := errors.New("simulated disk failure")

	r2019 := &failAfterHeaderReader{
		prefix: "HashOwner,HashApp,SampleCount,AverageAllocatedMb\n",
		err:    ioErr,
	}
	if _, err := ParseAzure2019MemoryDist(r2019); !errors.Is(err, ioErr) {
		t.Fatalf("ParseAzure2019MemoryDist err = %v, want wrapped %v", err, ioErr)
	}

	r2021 := &failAfterHeaderReader{
		prefix: "app,func,end_timestamp,duration\n",
		err:    ioErr,
	}
	if _, err := ParseAzure2021(r2021, nil, AzureTraceOptions{}); !errors.Is(err, ioErr) {
		t.Fatalf("ParseAzure2021 err = %v, want wrapped %v", err, ioErr)
	}
}

func TestParseAzure2021Int64OverflowDropped(t *testing.T) {
	raw := strings.Join([]string{
		"app,func,end_timestamp,duration",
		"appA,fn1,10.500,0.500",          // valid
		"appA,fn2,1e12,1.0",              // arrSec * 1e9 > MaxInt64 -> dropped
		"appA,fn3,2e12,1.5e12",           // durSec * 1e9 > MaxInt64 -> dropped
		"appA,fn4,9223372037.0,0.1",      // arrSec * 1e9 > MaxInt64 -> dropped
	}, "\n")

	tr, err := ParseAzure2021(strings.NewReader(raw), nil, AzureTraceOptions{MemSeed: 1})
	if err != nil {
		t.Fatalf("ParseAzure2021: %v", err)
	}
	if len(tr.Requests) != 1 || tr.DroppedRows != 3 {
		t.Fatalf("got len=%d dropped=%d, want len=1 dropped=3", len(tr.Requests), tr.DroppedRows)
	}
	if tr.Requests[0].ArrivalNs < 0 || tr.Requests[0].ExecDuration <= 0 {
		t.Fatalf("invalid parsed request: %+v", tr.Requests[0])
	}
}

func TestZipfAndRegimeRejectNonFiniteParams(t *testing.T) {
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := GenerateZipfTrace(ZipfConfig{ZipfS: bad}); err == nil {
			t.Errorf("GenerateZipfTrace accepted ZipfS=%v", bad)
		}
		if _, err := GenerateZipfTrace(ZipfConfig{ZipfV: bad}); err == nil {
			t.Errorf("GenerateZipfTrace accepted ZipfV=%v", bad)
		}
		if _, err := GenerateRegimeTrace(RegimeConfig{ZipfS: bad}); err == nil {
			t.Errorf("GenerateRegimeTrace accepted ZipfS=%v", bad)
		}
		if _, err := GenerateRegimeTrace(RegimeConfig{ZipfV: bad}); err == nil {
			t.Errorf("GenerateRegimeTrace accepted ZipfV=%v", bad)
		}
	}
}

// TestCommittedSampleFixturesDeterministicJSONAndCSV parses the committed tiny
// (< 20 KB) sample CSV fixtures under testdata/, runs the simulation + metrics
// pipeline twice with the same seed, and verifies byte-identical JSON and CSV
// output including all steady-state CSV columns.
func TestCommittedSampleFixturesDeterministicJSONAndCSV(t *testing.T) {
	traceFixture := filepath.Join("testdata", "azure2021_sample.csv")
	memFixture := filepath.Join("testdata", "azure2019_mem_sample.csv")

	var totalFixtureBytes int64
	for _, p := range []string{traceFixture, memFixture} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat fixture %s: %v", p, err)
		}
		totalFixtureBytes += fi.Size()
	}
	if totalFixtureBytes >= 20*1024 {
		t.Fatalf("committed fixtures size %d bytes exceeds 20 KB limit", totalFixtureBytes)
	}

	runFixture := func() ([]byte, []byte) {
		dist, err := LoadAzure2019MemoryDist(memFixture)
		if err != nil {
			t.Fatalf("LoadAzure2019MemoryDist: %v", err)
		}
		tr, err := LoadAzure2021(traceFixture, dist, AzureTraceOptions{MemSeed: 42})
		if err != nil {
			t.Fatalf("LoadAzure2021: %v", err)
		}
		collector := NewMetricsCollector(2 * time.Second)
		sched := newMockScheduler(0, 1.0, false)
		eng, err := NewEngine(Config{
			Workers:        2,
			WorkerRAMMB:    4096,
			WorkerCPUs:     4,
			StatusInterval: time.Second,
			Seed:           42,
			OnOutcome:      collector.RecordOutcome,
		}, sched)
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		tr.ScheduleAll(eng)
		summary := eng.Run()
		rep := collector.Finalize(RunMetadata{
			Policy:           "mock",
			Workload:         "testdata-azure2021",
			Seed:             42,
			Workers:          2,
			WorkerRAMMB:      4096,
			WorkerCPUs:       4,
			OversubRatio:     float64(tr.WorkingSetMB) / float64(2*4096),
			BurstMultiplier:  1.0,
			WorkingSetMB:     tr.WorkingSetMB,
			UniqueFunctions:  tr.UniqueFunctions,
			DroppedTraceRows: tr.DroppedRows,
		}, summary)

		var jbuf, cbuf bytes.Buffer
		if err := rep.WriteJSON(&jbuf); err != nil {
			t.Fatalf("WriteJSON: %v", err)
		}
		if err := rep.WriteCSV(&cbuf, true); err != nil {
			t.Fatalf("WriteCSV: %v", err)
		}
		return jbuf.Bytes(), cbuf.Bytes()
	}

	json1, csv1 := runFixture()
	json2, csv2 := runFixture()

	if !bytes.Equal(json1, json2) {
		t.Fatalf("fixture JSON output not byte-identical across runs")
	}
	if !bytes.Equal(csv1, csv2) {
		t.Fatalf("fixture CSV output not byte-identical across runs")
	}

	rows, err := csv.NewReader(bytes.NewReader(csv1)).ReadAll()
	if err != nil {
		t.Fatalf("csv.ReadAll: %v", err)
	}
	if len(rows) != 2 || len(rows[0]) != len(CSVHeaders()) || len(rows[1]) != len(CSVHeaders()) {
		t.Fatalf("unexpected fixture CSV shape: rows=%d cols=%d want=%d", len(rows), len(rows[0]), len(CSVHeaders()))
	}
	headerSet := make(map[string]bool, len(rows[0]))
	for _, h := range rows[0] {
		headerSet[h] = true
	}
	for _, col := range []string{"steady_warm_hits", "steady_cold_starts", "steady_rejected", "steady_ooms"} {
		if !headerSet[col] {
			t.Errorf("missing expected steady-state CSV column %q", col)
		}
	}
}
