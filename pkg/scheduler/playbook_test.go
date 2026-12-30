package scheduler_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"
	"unsafe"

	"faastq/pkg/scheduler"
)

func TestPlaybookTypesArePointerFreeAndCompact(t *testing.T) {
	types := []struct {
		name    string
		typ     reflect.Type
		size    uintptr
		maxSize uintptr
	}{
		{"PlaybookID", reflect.TypeOf(scheduler.PlaybookID(0)), unsafe.Sizeof(scheduler.PlaybookID(0)), 1},
		{"Playbook", reflect.TypeOf(scheduler.Playbook{}), unsafe.Sizeof(scheduler.Playbook{}), 40},
		{"WorkerState", reflect.TypeOf(scheduler.WorkerState{}), unsafe.Sizeof(scheduler.WorkerState{}), 32},
		{"WarmOffer", reflect.TypeOf(scheduler.WarmOffer{}), unsafe.Sizeof(scheduler.WarmOffer{}), 24},
	}

	for _, tc := range types {
		t.Run(tc.name, func(t *testing.T) {
			assertPointerFree(t, tc.typ, tc.name)
			if tc.size > tc.maxSize {
				t.Fatalf("%s size = %d bytes, want <= %d bytes", tc.name, tc.size, tc.maxSize)
			}
		})
	}
}

func TestDefaultPlaybooksMatchSpec(t *testing.T) {
	if scheduler.NumPlaybooks != 4 {
		t.Fatalf("NumPlaybooks = %d, want 4", scheduler.NumPlaybooks)
	}

	want := []struct {
		id        scheduler.PlaybookID
		name      string
		ttlScale  float32
		baseTTL   time.Duration
		cpuWeight uint32
		ramWeight uint32
		coldK     uint32
		packLow   bool
		spillover uint32
	}{
		{scheduler.PlaybookWarmFirst, "warm-first", 1.5, 90 * time.Second, 4, 1, 2, true, 12},
		{scheduler.PlaybookBalanced, "balanced", 1.0, 45 * time.Second, 5, 5, 2, true, 8},
		{scheduler.PlaybookMemoryTight, "memory-tight", 0.4, 15 * time.Second, 3, 10, 2, false, 8},
		{scheduler.PlaybookBurstSpread, "burst-spread", 0.8, 30 * time.Second, 10, 4, 4, false, 4},
	}

	for _, tc := range want {
		if !tc.id.Valid() {
			t.Fatalf("PlaybookID(%d).Valid() = false, want true", tc.id)
		}
		if got := tc.id.String(); got != tc.name {
			t.Fatalf("PlaybookID(%d).String() = %q, want %q", tc.id, got, tc.name)
		}

		pb, ok := scheduler.DefaultPlaybook(tc.id)
		if !ok {
			t.Fatalf("DefaultPlaybook(%v) returned ok=false", tc.id)
		}
		if pb.ID != tc.id ||
			pb.Epoch != 1 ||
			pb.TTLScale != tc.ttlScale ||
			pb.BaseTTL != tc.baseTTL ||
			pb.CPUWeight != tc.cpuWeight ||
			pb.RAMWeight != tc.ramWeight ||
			pb.ColdK != tc.coldK ||
			pb.PackAtLowLoad != tc.packLow ||
			pb.SpilloverLoadThresh != tc.spillover {
			t.Fatalf("DefaultPlaybooks[%v] mismatch: got %+v", tc.id, pb)
		}
	}

	// Invalid ID checks.
	invalid := scheduler.PlaybookID(scheduler.NumPlaybooks)
	if invalid.Valid() {
		t.Fatalf("expected invalid PlaybookID(%d).Valid() == false", invalid)
	}
	if invalid.String() != "unknown" {
		t.Fatalf("invalid PlaybookID.String() = %q, want unknown", invalid.String())
	}
	if _, ok := scheduler.DefaultPlaybook(invalid); ok {
		t.Fatalf("DefaultPlaybook(invalid) returned ok=true")
	}

	// Value-copy isolation: mutating returned copy does not mutate DefaultPlaybooks.
	copyPB, _ := scheduler.DefaultPlaybook(scheduler.PlaybookBalanced)
	copyPB.CPUWeight = 999
	if scheduler.DefaultPlaybooks[scheduler.PlaybookBalanced].CPUWeight != 5 {
		t.Fatalf("mutating DefaultPlaybook copy modified DefaultPlaybooks")
	}
}

func TestScoreWorkerNormalizationAndPlaybookPriorities(t *testing.T) {
	balanced := scheduler.DefaultPlaybooks[scheduler.PlaybookBalanced]
	burst := scheduler.DefaultPlaybooks[scheduler.PlaybookBurstSpread]
	memTight := scheduler.DefaultPlaybooks[scheduler.PlaybookMemoryTight]
	warmFirst := scheduler.DefaultPlaybooks[scheduler.PlaybookWarmFirst]

	// Exact normalized fixed-point check on Balanced (CPU=5, RAM=5, Thresh=8):
	// Load=4 -> loadNorm=500; 25% used RAM -> usedRAMRatio=250 -> 5*500 + 5*250 = 3750.
	wExact := scheduler.WorkerState{TotalRAMMB: 4096, FreeRAMMB: 3072, Load: 4}
	if got := scheduler.ScoreWorker(wExact, &balanced); got != 3750 {
		t.Fatalf("ScoreWorker(balanced exact) = %d, want 3750", got)
	}

	// Burst-Spread (CPU=10, RAM=4, Thresh=4) must prioritize lower CPU load
	// over moderate RAM pressure:
	// lowCPU:  Load=1 (norm 250), 50% RAM used (500) -> 10*250 + 4*500 = 4500
	// highCPU: Load=3 (norm 750), 20% RAM used (200) -> 10*750 + 4*200 = 8300
	lowCPUModRAM := scheduler.WorkerState{TotalRAMMB: 4000, FreeRAMMB: 2000, Load: 1}
	highCPULowRAM := scheduler.WorkerState{TotalRAMMB: 4000, FreeRAMMB: 3200, Load: 3}
	sLowCPU := scheduler.ScoreWorker(lowCPUModRAM, &burst)
	sHighCPU := scheduler.ScoreWorker(highCPULowRAM, &burst)
	if sLowCPU != 4500 || sHighCPU != 8300 || !(sLowCPU < sHighCPU) {
		t.Fatalf("Burst-Spread priority mismatch: lowCPU=%d highCPU=%d (want 4500 < 8300)", sLowCPU, sHighCPU)
	}

	// Memory-Tight (CPU=3, RAM=10, Thresh=8) must prioritize higher FreeRAMMB
	// over light CPU differences:
	// highFree: Load=2 (norm 250), 20% RAM used (200) -> 3*250 + 10*200 = 2750
	// lowFree:  Load=1 (norm 125), 80% RAM used (800) -> 3*125 + 10*800 = 8375
	highFreeLightCPU := scheduler.WorkerState{TotalRAMMB: 4000, FreeRAMMB: 3200, Load: 2}
	lowFreeLighterCPU := scheduler.WorkerState{TotalRAMMB: 4000, FreeRAMMB: 800, Load: 1}
	sHighFree := scheduler.ScoreWorker(highFreeLightCPU, &memTight)
	sLowFree := scheduler.ScoreWorker(lowFreeLighterCPU, &memTight)
	if sHighFree != 2750 || sLowFree != 8375 || !(sHighFree < sLowFree) {
		t.Fatalf("Memory-Tight priority mismatch: highFree=%d lowFree=%d (want 2750 < 8375)", sHighFree, sLowFree)
	}

	// Warm-First (CPU=4, RAM=1, Thresh=12): verifies commensurate scale without RAM drowning CPU.
	// Load=6 -> loadNorm=500; 50% RAM used -> usedRAMRatio=500 -> 4*500 + 1*500 = 2500.
	wWarm := scheduler.WorkerState{TotalRAMMB: 2000, FreeRAMMB: 1000, Load: 6}
	if got := scheduler.ScoreWorker(wWarm, &warmFirst); got != 2500 {
		t.Fatalf("ScoreWorker(warm-first) = %d, want 2500", got)
	}
}

func TestScoreWorkerEdgeCases(t *testing.T) {
	balanced := scheduler.DefaultPlaybooks[scheduler.PlaybookBalanced]

	// nil playbook returns MaxUint32 safely.
	if got := scheduler.ScoreWorker(scheduler.WorkerState{TotalRAMMB: 4096, FreeRAMMB: 4096}, nil); got != math.MaxUint32 {
		t.Fatalf("ScoreWorker(nil pb) = %d, want MaxUint32", got)
	}

	// TotalRAMMB == 0 must not divide by zero and assigns worst usedRAMRatio (1000).
	// Load=0 -> 5*0 + 5*1000 = 5000.
	if got := scheduler.ScoreWorker(scheduler.WorkerState{TotalRAMMB: 0, FreeRAMMB: 0, Load: 0}, &balanced); got != 5000 {
		t.Fatalf("ScoreWorker(TotalRAMMB=0) = %d, want 5000", got)
	}

	// FreeRAMMB > TotalRAMMB must not underflow; treated as 0 used RAM.
	// Load=0 -> 0.
	if got := scheduler.ScoreWorker(scheduler.WorkerState{TotalRAMMB: 1024, FreeRAMMB: 2048, Load: 0}, &balanced); got != 0 {
		t.Fatalf("ScoreWorker(FreeRAMMB > TotalRAMMB) = %d, want 0", got)
	}

	// SpilloverLoadThresh == 0 must clamp divisor to 1 (no div-by-zero) and cap loadNorm at 1000.
	zeroThreshPB := balanced
	zeroThreshPB.SpilloverLoadThresh = 0
	// Load=5 -> loadNorm=1000; 0% RAM used -> 5*1000 + 0 = 5000.
	if got := scheduler.ScoreWorker(scheduler.WorkerState{TotalRAMMB: 1024, FreeRAMMB: 1024, Load: 5}, &zeroThreshPB); got != 5000 {
		t.Fatalf("ScoreWorker(SpilloverLoadThresh=0) = %d, want 5000", got)
	}

	// Load exceeding SpilloverLoadThresh clamps loadNorm to 1000.
	// Load=100, Thresh=8 -> loadNorm=1000; 100% RAM used -> 5*1000 + 5*1000 = 10000.
	if got := scheduler.ScoreWorker(scheduler.WorkerState{TotalRAMMB: 1024, FreeRAMMB: 0, Load: 100}, &balanced); got != 10000 {
		t.Fatalf("ScoreWorker(Load > Thresh) = %d, want 10000", got)
	}

	// Extreme uint64 RAM values must not overflow usedRAMMB * 1000.
	// 50% of MaxUint64 used -> usedRAMRatio ~= 500 -> 5*0 + 5*500 = 2500.
	halfMax := uint64(math.MaxUint64 / 2)
	gotExtreme := scheduler.ScoreWorker(scheduler.WorkerState{TotalRAMMB: math.MaxUint64, FreeRAMMB: halfMax, Load: 0}, &balanced)
	if gotExtreme != 2500 {
		t.Fatalf("ScoreWorker(extreme uint64 RAM) = %d, want 2500", gotExtreme)
	}

	// Extreme weights saturate cleanly to MaxUint32 instead of wrapping around.
	hugePB := scheduler.Playbook{
		CPUWeight:           math.MaxUint32,
		RAMWeight:           math.MaxUint32,
		SpilloverLoadThresh: 1,
	}
	if got := scheduler.ScoreWorker(scheduler.WorkerState{TotalRAMMB: 1000, FreeRAMMB: 0, Load: 1}, &hugePB); got != math.MaxUint32 {
		t.Fatalf("ScoreWorker(extreme weights) = %d, want MaxUint32", got)
	}
}

// TestScoreWorkerUsesNoFloatOps statically inspects ScoreWorker and scoreWorker
// in playbook.go to guarantee strictly integer arithmetic on the hot path.
func TestScoreWorkerUsesNoFloatOps(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "playbook.go", nil, 0)
	if err != nil {
		t.Fatalf("parse playbook.go: %v", err)
	}

	checked := 0
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || (fn.Name.Name != "ScoreWorker" && fn.Name.Name != "scoreWorker") {
			continue
		}
		checked++
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.Ident:
				if x.Name == "float32" || x.Name == "float64" {
					t.Errorf("%s references floating-point type %s", fn.Name.Name, x.Name)
				}
			case *ast.BasicLit:
				if x.Kind == token.FLOAT {
					t.Errorf("%s contains floating-point literal %s", fn.Name.Name, x.Value)
				}
			}
			return true
		})
	}
	if checked != 2 {
		t.Fatalf("expected to inspect ScoreWorker and scoreWorker, inspected %d functions", checked)
	}
}

func TestPlaybookStoreSemanticsAndConcurrentSwaps(t *testing.T) {
	// Invalid initial ID defaults safely to PlaybookBalanced at Epoch 1.
	store := scheduler.NewPlaybookStore(scheduler.PlaybookID(99))
	initPB := store.Load()
	if initPB == nil || initPB.ID != scheduler.PlaybookBalanced || initPB.Epoch != 1 {
		t.Fatalf("unexpected initial playbook: %+v", initPB)
	}

	// Same-ID Swap is a no-op (does not bump Epoch).
	samePB, changed := store.Swap(scheduler.PlaybookBalanced)
	if changed || samePB.Epoch != 1 || samePB.ID != scheduler.PlaybookBalanced {
		t.Fatalf("expected no-op same-ID swap, got pb=%+v changed=%v", samePB, changed)
	}

	// Invalid-ID Swap is ignored safely.
	badPB, changed := store.Swap(scheduler.PlaybookID(255))
	if changed || badPB.Epoch != 1 {
		t.Fatalf("expected invalid-ID swap to be no-op, got pb=%+v changed=%v", badPB, changed)
	}

	// Swapping to a new ID increments Epoch and publishes immutable copy.
	nextPB, changed := store.Swap(scheduler.PlaybookBurstSpread)
	if !changed || nextPB.ID != scheduler.PlaybookBurstSpread || nextPB.Epoch != 2 {
		t.Fatalf("unexpected burst swap: pb=%+v changed=%v", nextPB, changed)
	}
	// Earlier snapshot must remain intact (immutability).
	if initPB.ID != scheduler.PlaybookBalanced || initPB.Epoch != 1 {
		t.Fatalf("previous playbook snapshot mutated: %+v", initPB)
	}

	// SwapCustom always bumps Epoch.
	custom := *nextPB
	custom.CPUWeight = 12
	customPB := store.SwapCustom(custom)
	if customPB.Epoch != 3 || customPB.CPUWeight != 12 {
		t.Fatalf("unexpected SwapCustom result: %+v", customPB)
	}

	// Concurrent readers + writers under -race: each reader must observe
	// monotonically non-decreasing epochs and coherent preset fields.
	raceStore := scheduler.NewPlaybookStore(scheduler.PlaybookBalanced)
	const (
		readers = 8
		writers = 2
		iters   = 500
	)
	var wg sync.WaitGroup
	wg.Add(readers + writers)

	for r := 0; r < readers; r++ {
		go func() {
			defer wg.Done()
			var lastEpoch uint64
			for i := 0; i < iters; i++ {
				pb := raceStore.Load()
				if pb == nil || !pb.ID.Valid() {
					t.Errorf("reader observed invalid playbook: %+v", pb)
					return
				}
				if pb.Epoch < lastEpoch {
					t.Errorf("non-monotonic epoch observed: %d < %d", pb.Epoch, lastEpoch)
					return
				}
				lastEpoch = pb.Epoch
				want := scheduler.DefaultPlaybooks[pb.ID]
				if pb.CPUWeight != want.CPUWeight || pb.RAMWeight != want.RAMWeight || pb.ColdK != want.ColdK {
					t.Errorf("incoherent playbook fields for %v: %+v", pb.ID, pb)
					return
				}
			}
		}()
	}

	for w := 0; w < writers; w++ {
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				id := scheduler.PlaybookID((wid + i) % scheduler.NumPlaybooks)
				raceStore.Swap(id)
			}
		}(w)
	}

	wg.Wait()
}

var benchScoreSink uint32
var benchPlaybookSink *scheduler.Playbook

func BenchmarkScoreWorker(b *testing.B) {
	pb := &scheduler.DefaultPlaybooks[scheduler.PlaybookBalanced]
	w := scheduler.WorkerState{
		TotalRAMMB: 8192,
		FreeRAMMB:  3072,
		Epoch:      4,
		Load:       3,
	}
	b.ReportAllocs()
	b.ResetTimer()
	var acc uint32
	for i := 0; i < b.N; i++ {
		acc += scheduler.ScoreWorker(w, pb)
	}
	benchScoreSink = acc
}

func BenchmarkPlaybookStoreLoad(b *testing.B) {
	store := scheduler.NewPlaybookStore(scheduler.PlaybookBalanced)
	b.ReportAllocs()
	b.ResetTimer()
	var pb *scheduler.Playbook
	for i := 0; i < b.N; i++ {
		pb = store.Load()
	}
	benchPlaybookSink = pb
}
