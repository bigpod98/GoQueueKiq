package server_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestBusyWorkerPresenceUsesEngineClock(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	engine := server.NewEngine(server.Config{Backend: memory.New(), Now: func() time.Time { return now }})
	for range 2 {
		if _, err := engine.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "work"}); err != nil {
			t.Fatal(err)
		}
	}
	request := kiq.FetchRequest{Queues: []string{"q", "other"}, Instance: "busy", Labels: map[string]string{"gpu": "nvenc"}, Concurrency: 2, LeaseSeconds: 60}
	var leases []*kiq.Lease
	for range 2 {
		lease, err := engine.Fetch(ctx, "worker", request)
		if err != nil || lease == nil {
			t.Fatalf("Fetch: %+v %v", lease, err)
		}
		leases = append(leases, lease)
	}
	initial, err := engine.Workers(ctx)
	if err != nil || len(initial) != 1 {
		t.Fatalf("Workers: %+v %v", initial, err)
	}
	want := initial[0]
	if want.Active != 2 {
		t.Fatalf("active count after claims = %d", want.Active)
	}
	// Saturated workers stop fetching. Heartbeat all slots over two TTLs.
	for range 31 {
		now = now.Add(20 * time.Second)
		for _, lease := range leases {
			if _, err := engine.Heartbeat(ctx, backend.LeaseRef{JobID: lease.Job.ID, LeaseID: lease.LeaseID, WorkerID: "worker"}, kiq.HeartbeatRequest{LeaseSeconds: 60}); err != nil {
				t.Fatal(err)
			}
		}
		workers, err := engine.Workers(ctx)
		want.LastSeen = now
		if err != nil || len(workers) != 1 || !reflect.DeepEqual(workers[0], want) {
			t.Fatalf("busy worker: %+v %v, want %+v", workers, err, want)
		}
	}
	// A rejected heartbeat must not keep the instance visible.
	now = now.Add(server.DefaultWorkerTTL)
	ref := backend.LeaseRef{JobID: leases[0].Job.ID, LeaseID: leases[0].LeaseID, WorkerID: "wrong-worker"}
	if _, err := engine.Heartbeat(ctx, ref, kiq.HeartbeatRequest{LeaseSeconds: 60}); !errors.Is(err, backend.ErrLeaseLost) {
		t.Fatalf("foreign heartbeat: %v", err)
	}
	workers, err := engine.Workers(ctx)
	if err != nil || len(workers) != 1 {
		t.Fatalf("TTL boundary: %+v %v", workers, err)
	}
	now = now.Add(time.Millisecond)
	workers, err = engine.Workers(ctx)
	if err != nil || len(workers) != 0 {
		t.Fatalf("inactive worker: %+v %v", workers, err)
	}
}

func TestWorkerMaintenanceUsesEngineCutoff(t *testing.T) {
	ctx := context.Background()
	b := memory.New()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	const ttl = 42 * time.Second
	engine := server.NewEngine(server.Config{Backend: b, WorkerTTL: ttl, Now: func() time.Time { return now }})
	if _, err := engine.Fetch(ctx, "worker", kiq.FetchRequest{Queues: []string{"q"}, Instance: "idle"}); err != nil {
		t.Fatal(err)
	}
	// No worker or metrics reads between the fetch and maintenance.
	now = now.Add(ttl)
	if result, err := engine.Tick(ctx); err != nil || result.WorkersPruned != 0 {
		t.Fatalf("TTL boundary: %+v %v", result, err)
	}
	now = now.Add(time.Millisecond)
	if result, err := engine.Tick(ctx); err != nil || result.WorkersPruned != 1 {
		t.Fatalf("stale worker maintenance: %+v %v", result, err)
	}
	workers, err := b.Workers(ctx, time.Time{})
	if err != nil || len(workers) != 0 {
		t.Fatalf("presence storage after maintenance: %+v %v", workers, err)
	}
}
