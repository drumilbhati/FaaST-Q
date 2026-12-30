package scheduler_test

import (
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"faastq/pkg/scheduler"
)

// stubScheduler verifies compile-time Scheduler interface satisfaction and
// exercises concurrent invocations under -race.
type stubScheduler struct {
	arrivals atomic.Uint64
	offers   atomic.Uint64
	evicts   atomic.Uint64
	statuses atomic.Uint64
}

var _ scheduler.Scheduler = (*stubScheduler)(nil)

func (s *stubScheduler) OnArrival(req scheduler.Request) scheduler.Decision {
	s.arrivals.Add(1)
	if req.MemReqMB == 0 {
		return scheduler.Decision{
			Rejected: true,
			Reason:   scheduler.RejectInvalidRequest,
		}
	}
	return scheduler.Decision{
		WorkerID: req.FnID,
		TTLScale: 1.0,
		IsWarm:   false,
		Rejected: false,
		Reason:   scheduler.RejectNone,
	}
}

func (s *stubScheduler) OnWorkerOffer(_ scheduler.OfferEvent)    { s.offers.Add(1) }
func (s *stubScheduler) OnWorkerEvict(_ scheduler.EvictEvent)    { s.evicts.Add(1) }
func (s *stubScheduler) OnWorkerStatus(_ scheduler.WorkerStatus) { s.statuses.Add(1) }

// assertPointerFree fails the test if t (or any nested field) contains a Go
// heap reference type (pointer, string, slice, map, chan, func, interface, or
// unsafe.Pointer), ensuring Go's GC can mark backing slices noscan.
func assertPointerFree(t *testing.T, typ reflect.Type, path string) {
	t.Helper()
	switch typ.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128:
		return
	case reflect.Array:
		assertPointerFree(t, typ.Elem(), path+"[]")
	case reflect.Struct:
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			assertPointerFree(t, f.Type, path+"."+f.Name)
		}
	default:
		t.Fatalf("type %s contains non-noscan kind %s (%s)", path, typ.Kind(), typ)
	}
}

func TestCoreStructsArePointerFree(t *testing.T) {
	types := []struct {
		name string
		typ  reflect.Type
	}{
		{"RejectReason", reflect.TypeOf(scheduler.RejectReason(0))},
		{"Request", reflect.TypeOf(scheduler.Request{})},
		{"Decision", reflect.TypeOf(scheduler.Decision{})},
		{"OfferEvent", reflect.TypeOf(scheduler.OfferEvent{})},
		{"EvictEvent", reflect.TypeOf(scheduler.EvictEvent{})},
		{"WorkerStatus", reflect.TypeOf(scheduler.WorkerStatus{})},
	}

	for _, tc := range types {
		t.Run(tc.name, func(t *testing.T) {
			assertPointerFree(t, tc.typ, tc.name)
		})
	}
}

func TestCoreStructSizes(t *testing.T) {
	// Verify compact, cache-friendly layouts with minimal alignment padding.
	tests := []struct {
		name    string
		got     uintptr
		maxSize uintptr
	}{
		{"Request", unsafe.Sizeof(scheduler.Request{}), 24},
		{"Decision", unsafe.Sizeof(scheduler.Decision{}), 16},
		{"OfferEvent", unsafe.Sizeof(scheduler.OfferEvent{}), 24},
		{"EvictEvent", unsafe.Sizeof(scheduler.EvictEvent{}), 32},
		{"WorkerStatus", unsafe.Sizeof(scheduler.WorkerStatus{}), 40},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got > tc.maxSize {
				t.Fatalf("%s size = %d bytes, want <= %d bytes", tc.name, tc.got, tc.maxSize)
			}
		})
	}
}

func TestZeroValueSemantics(t *testing.T) {
	var req scheduler.Request
	if req.ArrivalNs != 0 || req.ExecDuration != 0 || req.FnID != 0 || req.MemReqMB != 0 {
		t.Fatalf("unexpected non-zero Request zero value: %+v", req)
	}

	var dec scheduler.Decision
	if dec.Rejected || dec.IsWarm || dec.Reason != scheduler.RejectNone || dec.WorkerID != 0 || dec.TTLScale != 0 {
		t.Fatalf("unexpected Decision zero value: %+v", dec)
	}

	var ev scheduler.EvictEvent
	if ev.Forced || ev.WorkerEpoch != 0 || ev.EvictSeq != 0 || ev.WorkerID != 0 || ev.FnID != 0 || ev.MemMB != 0 {
		t.Fatalf("unexpected EvictEvent zero value: %+v", ev)
	}

	var off scheduler.OfferEvent
	if off.WorkerEpoch != 0 || off.TimestampNs != 0 || off.WorkerID != 0 || off.FnID != 0 {
		t.Fatalf("unexpected OfferEvent zero value: %+v", off)
	}

	var st scheduler.WorkerStatus
	if st.TotalRAMMB != 0 || st.FreeRAMMB != 0 || st.TimestampNs != 0 || st.EvictSeq != 0 || st.WorkerID != 0 || st.Load != 0 {
		t.Fatalf("unexpected WorkerStatus zero value: %+v", st)
	}
}

func TestRejectReasonString(t *testing.T) {
	tests := []struct {
		reason scheduler.RejectReason
		want   string
	}{
		{scheduler.RejectNone, "none"},
		{scheduler.RejectInsufficientRAM, "insufficient_ram"},
		{scheduler.RejectOverloaded, "overloaded"},
		{scheduler.RejectNoWorkers, "no_workers"},
		{scheduler.RejectInvalidRequest, "invalid_request"},
		{scheduler.RejectReason(255), "unknown"},
	}

	for _, tc := range tests {
		if got := tc.reason.String(); got != tc.want {
			t.Fatalf("RejectReason(%d).String() = %q, want %q", tc.reason, got, tc.want)
		}
	}
}

func TestSchedulerContractConcurrent(t *testing.T) {
	var sched scheduler.Scheduler = &stubScheduler{}

	const goroutines = 8
	const iters = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := range goroutines {
		go func(id uint32) {
			defer wg.Done()
			for i := range iters {
				dec := sched.OnArrival(scheduler.Request{
					ArrivalNs:    int64(i) * int64(time.Millisecond),
					ExecDuration: 50 * time.Millisecond,
					FnID:         id,
					MemReqMB:     256,
				})
				if dec.Rejected || dec.Reason != scheduler.RejectNone || dec.WorkerID != id {
					t.Errorf("unexpected decision: %+v", dec)
					return
				}
				sched.OnWorkerOffer(scheduler.OfferEvent{
					WorkerEpoch: uint64(i),
					TimestampNs: int64(i),
					WorkerID:    id,
					FnID:        id,
				})
				sched.OnWorkerEvict(scheduler.EvictEvent{
					WorkerEpoch: uint64(i + 1),
					WorkerID:    id,
					FnID:        id,
					MemMB:       256,
					Forced:      i%2 == 0,
				})
				sched.OnWorkerStatus(scheduler.WorkerStatus{
					TotalRAMMB:  8192,
					FreeRAMMB:   4096,
					TimestampNs: int64(i),
					WorkerID:    id,
					Load:        2,
				})
			}
		}(uint32(g))
	}
	wg.Wait()

	stub := sched.(*stubScheduler)
	want := uint64(goroutines * iters)
	if stub.arrivals.Load() != want || stub.offers.Load() != want ||
		stub.evicts.Load() != want || stub.statuses.Load() != want {
		t.Fatalf("event counts mismatch: arrivals=%d offers=%d evicts=%d statuses=%d, want %d each",
			stub.arrivals.Load(), stub.offers.Load(), stub.evicts.Load(), stub.statuses.Load(), want)
	}

	// Verify invalid request path.
	rej := sched.OnArrival(scheduler.Request{FnID: 1, MemReqMB: 0})
	if !rej.Rejected || rej.Reason != scheduler.RejectInvalidRequest {
		t.Fatalf("expected invalid request rejection, got %+v", rej)
	}
}
