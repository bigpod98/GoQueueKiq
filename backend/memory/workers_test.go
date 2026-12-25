package memory

import (
	"context"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestWorkerRefreshDoesNotGrowMaintenanceIndex(t *testing.T) {
	b := New()
	ctx := context.Background()
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	info := kiq.WorkerInfo{WorkerID: "busy", Instance: "instance", LastSeen: at}
	for i := range 1000 {
		info.LastSeen = at.Add(time.Duration(i) * time.Second)
		if err := b.RecordWorker(ctx, info); err != nil {
			t.Fatal(err)
		}
	}
	if len(b.workerSeen) != 1 {
		t.Fatalf("1000 refreshes created %d maintenance entries, want 1", len(b.workerSeen))
	}
	result, err := b.Tick(ctx, backend.Tick{Now: info.LastSeen, WorkersBefore: info.LastSeen, Limit: 1})
	if err != nil || result.WorkersPruned != 0 {
		t.Fatalf("latest refresh lost: %+v %v", result, err)
	}
	result, err = b.Tick(ctx, backend.Tick{Now: info.LastSeen, WorkersBefore: info.LastSeen.Add(time.Second), Limit: 1})
	if err != nil || result.WorkersPruned != 1 || len(b.workerSeen) != 0 || len(b.workers) != 0 {
		t.Fatalf("cleanup retained records: %+v %v, index=%d records=%d", result, err, len(b.workerSeen), len(b.workers))
	}
}
