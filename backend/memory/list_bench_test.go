package memory_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func BenchmarkListQueue(b *testing.B) {
	for _, unrelated := range []int{0, 1000, 100000} {
		b.Run(fmt.Sprintf("unrelated=%d", unrelated), func(b *testing.B) {
			store := memory.New()
			ctx := context.Background()
			for i := range unrelated + 100 {
				queue := "other"
				if i < 100 {
					queue = "target"
				}
				_, _, err := store.Enqueue(ctx, kiq.Job{ID: fmt.Sprintf("%09d", i), Queue: queue, State: kiq.StatePending, RunAt: time.Unix(0, 0)})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				list, err := store.List(ctx, backend.ListQuery{State: kiq.StatePending, Queue: "target", Cursor: "50", Limit: 10})
				if err != nil || len(list.Jobs) != 10 {
					b.Fatalf("List: %+v %v", list, err)
				}
			}
		})
	}
}
