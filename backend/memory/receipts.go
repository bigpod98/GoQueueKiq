package memory

import (
	"container/heap"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// receipt is the original response of an enqueue, claim or schedule
// creation. It is stored once and never changes until it expires.
type receipt struct {
	key string
	at  time.Time
	job kiq.Job
	ok  bool
}

// receiptHeap orders receipts by operation time, oldest first. Operations
// can arrive out of order. Every stored receipt has exactly one entry, so
// cleanup touches only receipts it removes, however many are retained.
type receiptHeap []*receipt

func (h receiptHeap) Len() int           { return len(h) }
func (h receiptHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h receiptHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *receiptHeap) Push(value any)    { *h = append(*h, value.(*receipt)) }
func (h *receiptHeap) Pop() any {
	last := len(*h) - 1
	oldest := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return oldest
}

// operation returns a detached receipt; called under the backend lock.
func (b *Backend) operation(key string, at time.Time) (receipt, bool, error) {
	if b.hasReplayCutoff && at.Before(b.replayBefore) {
		return receipt{}, false, backend.ErrOperationExpired
	}
	stored, ok := b.receipts[key]
	if !ok {
		return receipt{}, false, nil
	}
	r := *stored
	r.job = clone(&stored.job)
	return r, true, nil
}

// remember stores the response of an operation that operation just reported
// as new; called under the same lock. The job must share nothing mutable.
func (b *Backend) remember(key string, at time.Time, job kiq.Job, ok bool) {
	r := &receipt{key: key, at: at, job: job, ok: ok}
	b.receipts[key] = r
	heap.Push(&b.receiptAge, r)
}

// expireReceipts removes up to limit receipts older than the replay cutoff,
// oldest first; called under the backend lock. The cutoff fences the rest.
func (b *Backend) expireReceipts(limit int) {
	for ; limit > 0 && b.hasReplayCutoff && len(b.receiptAge) > 0; limit-- {
		if !b.receiptAge[0].at.Before(b.replayBefore) {
			return
		}
		delete(b.receipts, heap.Pop(&b.receiptAge).(*receipt).key)
	}
}
