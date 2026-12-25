package redisbackend_test

import (
	"context"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/redis/go-redis/v9"
)

// Pause cleanup just before its atomic operation. Also recognize the old
// split read/delete implementation, pausing after its stale-candidate read;
// this makes the original lost-refresh defect fail deterministically.
type cleanupGate struct {
	pending, resume chan struct{}
	once            sync.Once
}

func (h *cleanupGate) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}
func (h *cleanupGate) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *cleanupGate) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		pause := func() {
			h.once.Do(func() {
				close(h.pending)
				select {
				case <-h.resume:
				case <-ctx.Done():
				}
			})
		}
		if cmd.Name() == "evalsha" || cmd.Name() == "eval" {
			pause()
		}
		err := next(ctx, cmd)
		if cmd.Name() == "zrangebyscore" {
			pause()
		}
		return err
	}
}

func TestReorderedHeartbeatAcrossReplicas(t *testing.T) {
	b, raw, prefix := open(t)
	defer b.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	enqueue(t, b, newJob("q", "", t0))
	lease := ref(claim(t, b, "q", t0))
	// A lease claimed before upgrade has no renewal timestamp.
	if err := raw.HDel(ctx, prefix+"job:"+lease.JobID, "renewedAt").Err(); err != nil {
		t.Fatal(err)
	}
	gate := &cleanupGate{pending: make(chan struct{}), resume: make(chan struct{})}
	raw.AddHook(gate)
	first := server.NewEngine(server.Config{
		Backend: redisbackend.New(raw, redisbackend.Options{Prefix: prefix}),
		Now:     func() time.Time { return t0.Add(15 * time.Second) },
	})
	second := server.NewEngine(server.Config{Backend: b, Now: func() time.Time { return t0.Add(30 * time.Second) }})
	// Hold the first script after the engine has chosen its deadline.
	var delayed kiq.HeartbeatResponse
	done := make(chan error, 1)
	go func() {
		var err error
		delayed, err = first.Heartbeat(ctx, lease, kiq.HeartbeatRequest{LeaseSeconds: 60})
		done <- err
	}()
	select {
	case <-gate.pending:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	fresh, err := second.Heartbeat(ctx, lease, kiq.HeartbeatRequest{LeaseSeconds: 60})
	close(gate.resume)
	if err != nil || fresh.Stale || !fresh.Deadline.Equal(t0.Add(90*time.Second)) {
		t.Fatalf("newer renewal: %+v %v", fresh, err)
	}
	if err := <-done; err != nil || !delayed.Stale || !delayed.Deadline.Equal(fresh.Deadline) {
		t.Fatalf("delayed renewal: %+v %v", delayed, err)
	}
}

func TestWorkerRefreshDuringCleanup(t *testing.T) {
	for _, maintenance := range []bool{false, true} {
		name := "list"
		if maintenance {
			name = "tick"
		}
		t.Run(name, func(t *testing.T) { testWorkerRefreshDuringCleanup(t, maintenance) })
	}
}

func testWorkerRefreshDuringCleanup(t *testing.T, maintenance bool) {
	rawURL := os.Getenv("KIQ_TEST_REDIS_URL")
	if rawURL == "" {
		t.Skip("KIQ_TEST_REDIS_URL is not set")
	}
	for _, activity := range []string{"fetch", "heartbeat"} {
		t.Run(activity, func(t *testing.T) {
			options, err := redis.ParseURL(rawURL)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			prefix := "{worker-race-" + kiq.NewToken()[:12] + "}:"
			writer := redis.NewClient(options)
			defer writer.Close()
			defer func() {
				keys, _ := writer.Keys(context.Background(), prefix+"*").Result()
				if len(keys) > 0 {
					writer.Del(context.Background(), keys...)
				}
			}()
			b := redisbackend.New(writer, redisbackend.Options{Prefix: prefix})
			at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			info := kiq.WorkerInfo{WorkerID: "w", Instance: "instance", Queues: []string{"q"}, Labels: map[string]string{"gpu": "nvenc"}, Concurrency: 1, LastSeen: at}
			if err := b.RecordWorker(ctx, info); err != nil {
				t.Fatal(err)
			}
			job := kiq.Job{ID: "job", Queue: "q", Type: "work", Args: []byte(`{}`), State: kiq.StatePending, CreatedAt: at, RunAt: at, MaxAttempts: 3}
			if _, _, err := b.Enqueue(ctx, job); err != nil {
				t.Fatal(err)
			}
			held, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, WorkerID: info.WorkerID, Instance: info.Instance, LeaseID: "lease", Now: at, Deadline: at.Add(10 * time.Minute)})
			if err != nil || !ok {
				t.Fatalf("Claim: %v %v", ok, err)
			}
			reader := redis.NewClient(options)
			defer reader.Close()
			gate := &cleanupGate{pending: make(chan struct{}), resume: make(chan struct{})}
			reader.AddHook(gate)
			cleanup := redisbackend.New(reader, redisbackend.Options{Prefix: prefix})
			type result struct {
				workers []kiq.WorkerInfo
				err     error
			}
			done := make(chan result, 1)
			cutoff := at.Add(time.Minute)
			go func() {
				if maintenance {
					_, err := cleanup.Tick(ctx, backend.Tick{Now: cutoff, WorkersBefore: cutoff, Limit: 1})
					done <- result{err: err}
				} else {
					workers, err := cleanup.Workers(ctx, cutoff)
					done <- result{workers, err}
				}
			}()
			select {
			case <-gate.pending:
			case <-ctx.Done():
				t.Fatal("cleanup did not reach gate")
			}
			now := at.Add(6 * time.Minute)
			if activity == "fetch" {
				info.LastSeen = now
				err = b.RecordWorker(ctx, info)
			} else {
				_, err = b.Heartbeat(ctx, backend.LeaseRef{JobID: held.ID, LeaseID: held.LeaseID, WorkerID: info.WorkerID}, now, now.Add(time.Minute), nil)
			}
			close(gate.resume)
			if err != nil {
				t.Fatal(err)
			}
			got := <-done
			if got.err != nil {
				t.Fatal(got.err)
			}
			if maintenance {
				// Read without filtering to check actual stored presence.
				got.workers, got.err = b.Workers(ctx, time.Time{})
			}
			if got.err != nil || len(got.workers) != 1 {
				t.Fatalf("refreshed worker lost during pending cleanup: %+v %v", got.workers, got.err)
			}
			w := got.workers[0]
			if !w.LastSeen.Equal(now) || w.Instance != info.Instance || strings.Join(w.Queues, ",") != "q" || w.Labels["gpu"] != "nvenc" || w.Concurrency != 1 || w.Active != 1 {
				t.Fatalf("refresh lost metadata/count: %+v", w)
			}
			workers, err := b.Workers(ctx, now.Add(time.Millisecond))
			if err != nil || len(workers) != 0 {
				t.Fatalf("worker did not expire: %+v %v", workers, err)
			}
		})
	}
}

func TestWorkerMaintenanceRemovesStoredRecords(t *testing.T) {
	b, raw, prefix := open(t)
	t.Cleanup(func() { _ = b.Close() })
	ctx := context.Background()
	for _, instance := range []string{"a", "b", "c"} {
		if err := b.RecordWorker(ctx, kiq.WorkerInfo{WorkerID: "stale", Instance: instance, LastSeen: t0}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.RecordWorker(ctx, kiq.WorkerInfo{WorkerID: "fresh", LastSeen: t0.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	// Inspect both storage structures without invoking Workers or metrics.
	for _, want := range []int64{3, 2, 1, 1} {
		if _, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Hour), WorkersBefore: t0.Add(time.Millisecond), Limit: 1}); err != nil {
			t.Fatal(err)
		}
		if n, err := raw.HLen(ctx, prefix+"workers").Result(); err != nil || n != want {
			t.Fatalf("worker descriptions = %d %v, want %d", n, err, want)
		}
		if n, err := raw.ZCard(ctx, prefix+"workers:seen").Result(); err != nil || n != want {
			t.Fatalf("presence index entries = %d %v, want %d", n, err, want)
		}
	}
	if seen, err := raw.ZScore(ctx, prefix+"workers:seen", "fresh/").Result(); err != nil || seen != float64(t0.Add(time.Second).UnixMilli()) {
		t.Fatalf("fresh index entry lost: %v %v", seen, err)
	}
}
