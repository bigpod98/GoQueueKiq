package memory

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// maxSizeJobs stores count pending jobs that share one args value of the
// default maximum size, so the fixture itself stays small.
func maxSizeJobs(count int) *Backend {
	b := New()
	args := json.RawMessage(`"` + strings.Repeat("x", kiq.DefaultArgsLimit-2) + `"`)
	at := time.UnixMilli(1_800_000_000_000).UTC()
	for i := range count {
		job := &kiq.Job{ID: fmt.Sprintf("%06d", i), Queue: "q", Type: "t", Args: args, State: kiq.StatePending,
			MaxAttempts: 1, CreatedAt: at, RunAt: at}
		b.jobs[job.ID] = job
		b.addIndex(job)
	}
	return b
}

// TestListMemoryIsBounded lists 500 jobs of the maximum args size, 500 MiB
// in all, and checks that the page allocates in proportion to its budget:
// one copy of the jobs it holds and their JSON for measuring.
func TestListMemoryIsBounded(t *testing.T) {
	engine := server.NewEngine(server.Config{Backend: maxSizeJobs(server.MaxListLimit)})
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	list, err := engine.List(t.Context(), backend.ListQuery{State: kiq.StatePending, Limit: server.MaxListLimit})
	runtime.ReadMemStats(&after)
	if err != nil || len(list.Jobs) != 15 || list.NextCursor != "15" {
		t.Fatalf("List: %d jobs, cursor %q, %v", len(list.Jobs), list.NextCursor, err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 4*server.DefaultListBytes {
		t.Fatalf("a page of %d MiB allocated %d MiB", server.DefaultListBytes>>20, allocated>>20)
	}
}

// BenchmarkListMaxSizeJobs lists 500 jobs of the maximum args size through
// the engine's default budget. B/op is everything the page allocated.
func BenchmarkListMaxSizeJobs(b *testing.B) {
	engine := server.NewEngine(server.Config{Backend: maxSizeJobs(server.MaxListLimit)})
	b.ReportAllocs()
	for b.Loop() {
		list, err := engine.List(b.Context(), backend.ListQuery{State: kiq.StatePending, Limit: server.MaxListLimit})
		if err != nil || len(list.Jobs) != 15 || list.NextCursor != "15" {
			b.Fatalf("List: %d jobs, cursor %q, %v", len(list.Jobs), list.NextCursor, err)
		}
	}
}
