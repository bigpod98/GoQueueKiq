package memory

import (
	"cmp"
	"slices"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

type indexKey struct {
	state kiq.State
	queue string
}

func compareJobs(a, b *kiq.Job) int {
	return cmp.Or(Score(a).Compare(Score(b)), cmp.Compare(a.ID, b.ID))
}

// Sorted slices trade linear insertion/removal for page reads proportional
// only to the requested page. Keys partition both by state and by queue.
func (b *Backend) addIndex(job *kiq.Job) {
	for _, queue := range []string{"", job.Queue} {
		key := indexKey{job.State, queue}
		entries := b.indexes[key]
		i, _ := slices.BinarySearchFunc(entries, job, compareJobs)
		b.indexes[key] = slices.Insert(entries, i, job)
	}
}

func (b *Backend) removeIndex(job *kiq.Job) {
	for _, queue := range []string{"", job.Queue} {
		key := indexKey{job.State, queue}
		entries := b.indexes[key]
		if i, found := slices.BinarySearchFunc(entries, job, compareJobs); found {
			entries = slices.Delete(entries, i, i+1)
			if len(entries) == 0 {
				delete(b.indexes, key)
			} else {
				b.indexes[key] = entries
			}
		}
	}
}

// Remove before changing ordering fields; restore under the same lock.
func (b *Backend) updateIndex(job *kiq.Job) func() {
	b.removeIndex(job)
	return func() {
		b.addIndex(job)
		if job.State != kiq.StateActive {
			delete(b.leaseWorkers, job.ID)
			delete(b.renewedAt, job.ID)
		}
	}
}
