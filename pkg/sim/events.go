package sim

import "faastq/pkg/scheduler"

// EventKind identifies the type of discrete event scheduled in eventHeap.
type EventKind uint8

const (
	// EventArrival triggers Scheduler.OnArrival for an incoming open-loop request.
	EventArrival EventKind = iota
	// EventComplete marks completion of an invocation on a worker CPU slot.
	EventComplete
	// EventOffer delivers an asynchronous worker OFFER notification to the scheduler.
	EventOffer
	// EventTTLExpire attempts to expire an idle sandbox if its generation still matches.
	EventTTLExpire
	// EventEvict delivers an asynchronous worker EVICT notification to the scheduler.
	EventEvict
	// EventStatusHeartbeat emits WorkerStatus reports for all workers.
	EventStatusHeartbeat
	// EventPeriodicTick invokes an optional periodic callback (e.g. simulated Coach).
	EventPeriodicTick
)

// Event represents a single scheduled simulation transition ordered strictly by
// (TimeNs, Seq) ascending for bit-for-bit deterministic replay.
type Event struct {
	TimeNs      int64
	Seq         uint64
	SandboxID   uint64
	SandboxGen  uint64
	WorkerEpoch uint64
	EvictSeq    uint64
	Request     scheduler.Request
	WorkerID    uint32
	FnID        uint32
	MemMB       uint32
	TTLScale    float32
	IsCold      bool
	Forced      bool
	Kind        EventKind
}

// eventHeap is a typed binary min-heap over []Event (avoiding container/heap
// interface boxing) ordered by (TimeNs, Seq) ascending.
type eventHeap []Event

func (h eventHeap) len() int { return len(h) }

func (h eventHeap) less(i, j int) bool {
	if h[i].TimeNs != h[j].TimeNs {
		return h[i].TimeNs < h[j].TimeNs
	}
	return h[i].Seq < h[j].Seq
}

func (h *eventHeap) push(ev Event) {
	*h = append(*h, ev)
	h.siftUp(len(*h) - 1)
}

func (h *eventHeap) pop() Event {
	s := *h
	top := s[0]
	last := len(s) - 1
	s[0] = s[last]
	s[last] = Event{} // clear for hygiene
	s = s[:last]
	*h = s
	if len(s) > 0 {
		h.siftDown(0)
	}
	return top
}

func (h eventHeap) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !h.less(i, parent) {
			break
		}
		h[i], h[parent] = h[parent], h[i]
		i = parent
	}
}

func (h eventHeap) siftDown(i int) {
	n := len(h)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		smallest := left
		right := left + 1
		if right < n && h.less(right, left) {
			smallest = right
		}
		if !h.less(smallest, i) {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}
