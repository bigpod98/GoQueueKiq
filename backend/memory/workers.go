package memory

import "github.com/bigpod98/GoQueueKiq/kiq"

// Each instance has one heap entry, updated in place on fetch and heartbeat.
// This bounds both maintenance work and index storage despite frequent refreshes.
type workerPresence struct {
	kiq.WorkerInfo
	index int
}

type workerHeap []*workerPresence

func (h workerHeap) Len() int           { return len(h) }
func (h workerHeap) Less(i, j int) bool { return h[i].LastSeen.Before(h[j].LastSeen) }
func (h workerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *workerHeap) Push(value any) {
	presence := value.(*workerPresence)
	presence.index = len(*h)
	*h = append(*h, presence)
}
func (h *workerHeap) Pop() any {
	last := len(*h) - 1
	presence := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	presence.index = -1
	return presence
}
