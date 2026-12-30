package scheduler

// warmHeap is a custom typed binary min-heap directly over []WarmOffer.
//
// Implementing the heap directly avoids container/heap's any/interface boxing,
// preserving 0 B/op and 0 allocs/op on the hot dispatch path. Because WarmOffer
// is pointer-free (noscan), Go's GC skips scanning the backing slice.
type warmHeap []WarmOffer

func (h warmHeap) len() int {
	return len(h)
}

func (h warmHeap) peek() WarmOffer {
	return h[0]
}

// less orders WarmOffer entries ascending by fixed-point Score (lower is
// better), breaking ties deterministically by WorkerID then WorkerEpoch.
func (h warmHeap) less(i, j int) bool {
	if h[i].Score != h[j].Score {
		return h[i].Score < h[j].Score
	}
	if h[i].WorkerID != h[j].WorkerID {
		return h[i].WorkerID < h[j].WorkerID
	}
	return h[i].WorkerEpoch < h[j].WorkerEpoch
}

func (h *warmHeap) push(o WarmOffer) {
	*h = append(*h, o)
	h.siftUp(len(*h) - 1)
}

func (h *warmHeap) pop() WarmOffer {
	s := *h
	top := s[0]
	last := len(s) - 1
	s[0] = s[last]
	s[last] = WarmOffer{}
	s = s[:last]
	*h = s
	if len(s) > 0 {
		h.siftDown(0)
	}
	return top
}

// replaceTop overwrites the root offer and restores heap order in place without
// slice length churn, used by bounded lazy PlaybookEpoch re-scoring.
func (h warmHeap) replaceTop(o WarmOffer) {
	h[0] = o
	h.siftDown(0)
}

func (h warmHeap) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !h.less(i, parent) {
			break
		}
		h[i], h[parent] = h[parent], h[i]
		i = parent
	}
}

func (h warmHeap) siftDown(i int) {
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
