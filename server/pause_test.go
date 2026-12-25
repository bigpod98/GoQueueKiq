package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/bigpod98/GoQueueKiq/worker"
)

// sharedBackends returns two backends sharing storage, as two kiqd
// replicas would: one memory backend twice, or two Redis clients on one
// fresh prefix.
func sharedBackends(t *testing.T, kind string) (backend.Backend, backend.Backend) {
	t.Helper()
	if kind == "memory" {
		b := memory.New()
		return b, b
	}
	rawURL := os.Getenv("KIQ_TEST_REDIS_URL")
	if rawURL == "" {
		t.Skip("KIQ_TEST_REDIS_URL is not set")
	}
	options, err := redis.ParseURL(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "{kiq-pause-test-" + kiq.NewToken()[:12] + "}:"
	t.Cleanup(func() {
		raw := redis.NewClient(options)
		defer raw.Close()
		if keys := raw.Keys(context.Background(), prefix+"*").Val(); len(keys) > 0 {
			raw.Del(context.Background(), keys...)
		}
	})
	open := func() backend.Backend {
		b := redisbackend.New(redis.NewClient(options), redisbackend.Options{Prefix: prefix})
		t.Cleanup(func() { _ = b.Close() })
		return b
	}
	return open(), open()
}

func decodeQueue(t *testing.T, body string) kiq.QueueStats {
	t.Helper()
	var stats kiq.QueueStats
	if err := json.Unmarshal([]byte(body), &stats); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return stats
}

// TestQueuePauseAuthorization checks that only admins may inspect, pause,
// and resume a queue, that queue scope applies to each, and that rejected
// requests change nothing.
func TestQueuePauseAuthorization(t *testing.T) {
	ctx := context.Background()
	for _, role := range []string{"producer", "worker", "metrics", "admin"} {
		for _, scoped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/scoped=%v", role, scoped), func(t *testing.T) {
				e := server.NewEngine(server.Config{Backend: memory.New()})
				if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "private", Type: "t"}); err != nil {
					t.Fatal(err)
				}
				creds, token := regressionCredentials(t, role, scoped)
				h := server.NewHandler(e, creds, nil)
				for _, queue := range []string{"public", "private"} {
					want := 200
					if role != "admin" {
						want = 403
					} else if scoped && queue == "private" {
						want = 403
					}
					for _, action := range []struct{ method, path, body string }{
						{"GET", "/v1/queues/" + queue, ""},
						{"POST", "/v1/queues/" + queue + "/pause", "{}"},
						{"GET", "/v1/queues/" + queue, ""},
						{"POST", "/v1/queues/" + queue + "/resume", "{}"},
					} {
						w := request(h, token, action.method, action.path, strings.NewReader(action.body))
						if w.Code != want {
							t.Fatalf("%s %s: %d %s, want %d", action.method, action.path, w.Code, w.Body, want)
						}
						if want == 403 {
							var failure kiq.ErrorResponse
							if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || failure.Error != kiq.CodeForbidden ||
								strings.Contains(w.Body.String(), "pending") {
								t.Fatalf("%s %s: %s", action.method, action.path, w.Body)
							}
						}
					}
					if want == 403 {
						// A rejected pause must not have taken effect.
						if _, err := e.PauseQueue(ctx, queue); err != nil {
							t.Fatal(err)
						}
						if w := request(h, token, "POST", "/v1/queues/"+queue+"/resume", strings.NewReader("{}")); w.Code != 403 {
							t.Fatalf("resume %s: %d", queue, w.Code)
						}
						if stats, err := e.Queue(ctx, queue); err != nil || !stats.Paused {
							t.Fatalf("rejected resume took effect: %+v %v", stats, err)
						}
						if _, err := e.ResumeQueue(ctx, queue); err != nil {
							t.Fatal(err)
						}
					}
				}
				if w := request(h, "", "POST", "/v1/queues/public/pause", strings.NewReader("{}")); w.Code != 401 {
					t.Fatalf("unauthenticated pause: %d", w.Code)
				}
				if stats, err := e.Queue(ctx, "public"); err != nil || stats.Paused {
					t.Fatalf("public queue after the matrix: %+v %v", stats, err)
				}
			})
		}
	}
}

// TestQueuePauseHTTPContract checks the responses of the queue routes:
// idempotent pause and resume returning the queue, strict bodies, name
// validation, and how unknown queues are reported.
func TestQueuePauseHTTPContract(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	clock := now
	e := server.NewEngine(server.Config{Backend: memory.New(), Now: func() time.Time { return clock }})
	creds, token := regressionCredentials(t, "admin", false)
	h := server.NewHandler(e, creds, nil)
	if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "maint", Type: "t"}); err != nil {
		t.Fatal(err)
	}

	w := request(h, token, "POST", "/v1/queues/maint/pause", strings.NewReader("{}"))
	stats := decodeQueue(t, w.Body.String())
	if w.Code != 200 || stats.Name != "maint" || !stats.Paused || stats.PausedAt == nil || !stats.PausedAt.Equal(now) || stats.Pending != 1 {
		t.Fatalf("pause: %d %s", w.Code, w.Body)
	}
	if !strings.Contains(w.Body.String(), `"pausedAt":"2026-03-04T05:06:07Z"`) {
		t.Fatalf("pause time encoding: %s", w.Body)
	}
	clock = now.Add(time.Minute)
	w = request(h, token, "POST", "/v1/queues/maint/pause", strings.NewReader("{}"))
	if stats := decodeQueue(t, w.Body.String()); w.Code != 200 || !stats.PausedAt.Equal(now) || stats.LatencySeconds != 60 {
		t.Fatalf("repeated pause: %d %s", w.Code, w.Body)
	}
	w = request(h, token, "GET", "/v1/queues/maint", nil)
	if stats := decodeQueue(t, w.Body.String()); w.Code != 200 || !stats.Paused || stats.Pending != 1 {
		t.Fatalf("inspect paused: %d %s", w.Code, w.Body)
	}
	w = request(h, token, "GET", "/v1/queues", nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"paused":true`) {
		t.Fatalf("queue list: %d %s", w.Code, w.Body)
	}

	for _, body := range []string{"", "null", `{"reason":"x"}`, "{} {}", "[]"} {
		w = request(h, token, "POST", "/v1/queues/maint/resume", strings.NewReader(body))
		if w.Code != 400 || !strings.Contains(w.Body.String(), kiq.CodeInvalidRequest) {
			t.Fatalf("resume with %q: %d %s", body, w.Code, w.Body)
		}
	}
	if stats, err := e.Queue(ctx, "maint"); err != nil || !stats.Paused {
		t.Fatalf("an invalid resume took effect: %+v %v", stats, err)
	}
	for _, path := range []string{"/v1/queues/-bad", "/v1/queues/" + strings.Repeat("q", 129)} {
		for _, suffix := range []string{"", "/pause", "/resume"} {
			method, body := "POST", strings.NewReader("{}")
			if suffix == "" {
				method = "GET"
			}
			if w := request(h, token, method, path+suffix, body); w.Code != 400 {
				t.Fatalf("%s %s: %d %s", method, path+suffix, w.Code, w.Body)
			}
		}
	}

	w = request(h, token, "POST", "/v1/queues/maint/resume", strings.NewReader("{}"))
	if stats := decodeQueue(t, w.Body.String()); w.Code != 200 || stats.Paused || stats.PausedAt != nil || stats.Pending != 1 {
		t.Fatalf("resume: %d %s", w.Code, w.Body)
	}
	if strings.Contains(w.Body.String(), "pausedAt") {
		t.Fatalf("resumed queue reports a pause time: %s", w.Body)
	}
	if w = request(h, token, "POST", "/v1/queues/maint/resume", strings.NewReader("{}")); w.Code != 200 {
		t.Fatalf("repeated resume: %d %s", w.Code, w.Body)
	}

	// Unknown queues are reported empty and unpaused; pausing one makes it
	// known, resuming one does not.
	w = request(h, token, "GET", "/v1/queues/nothing-yet", nil)
	if stats := decodeQueue(t, w.Body.String()); w.Code != 200 || stats.Name != "nothing-yet" || stats.Paused || stats.Pending != 0 {
		t.Fatalf("unknown queue: %d %s", w.Code, w.Body)
	}
	request(h, token, "POST", "/v1/queues/typo/resume", strings.NewReader("{}"))
	request(h, token, "POST", "/v1/queues/upcoming/pause", strings.NewReader("{}"))
	queues, err := e.Queues(ctx)
	if err != nil || len(queues) != 2 || queues[0].Name != "maint" || queues[1].Name != "upcoming" || !queues[1].Paused {
		t.Fatalf("Queues: %+v %v", queues, err)
	}
}

// TestQueuePauseAcrossReplicas pauses through one kiqd replica and checks
// that another sharing the storage issues no lease from the queue while
// still serving other queues, then that a long poll waiting on each
// replica resumes: at once on the replica that handled the resume, and
// within the poll interval on the other.
func TestQueuePauseAcrossReplicas(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			first, second := sharedBackends(t, kind)
			a := server.NewEngine(server.Config{Backend: first})
			b := server.NewEngine(server.Config{Backend: second})
			creds, token := regressionCredentials(t, "admin", false)
			ha, hb := server.NewHandler(a, creds, nil), server.NewHandler(b, creds, nil)
			for range 2 {
				if _, err := a.Enqueue(ctx, kiq.EnqueueRequest{Queue: "maint", Type: "t"}); err != nil {
					t.Fatal(err)
				}
			}
			other, err := b.Enqueue(ctx, kiq.EnqueueRequest{Queue: "other", Type: "t"})
			if err != nil {
				t.Fatal(err)
			}
			if w := request(ha, token, "POST", "/v1/queues/maint/pause", strings.NewReader("{}")); w.Code != 200 {
				t.Fatalf("pause: %d %s", w.Code, w.Body)
			}
			w := request(hb, token, "POST", "/v1/fetch", strings.NewReader(`{"queues":["maint","other"]}`))
			var lease kiq.Lease
			if err := json.Unmarshal(w.Body.Bytes(), &lease); w.Code != 200 || err != nil || lease.Job.ID != other.Job.ID {
				t.Fatalf("fetch through the other replica: %d %s", w.Code, w.Body)
			}
			if w := request(hb, token, "POST", "/v1/fetch", strings.NewReader(`{"queues":["maint"],"waitSeconds":1}`)); w.Code != 204 {
				t.Fatalf("fetch from the paused queue: %d %s", w.Code, w.Body)
			}
			if w := request(hb, token, "GET", "/v1/queues/maint", nil); !decodeQueue(t, w.Body.String()).Paused {
				t.Fatalf("other replica does not report the pause: %s", w.Body)
			}

			type result struct {
				lease *kiq.Lease
				err   error
				at    time.Time
			}
			fetch := func(e *server.Engine) chan result {
				done := make(chan result, 1)
				go func() {
					lease, err := e.Fetch(ctx, "w", kiq.FetchRequest{Queues: []string{"maint"}, WaitSeconds: 10})
					done <- result{lease, err, time.Now()}
				}()
				return done
			}
			onA, onB := fetch(a), fetch(b)
			// Resume between two polls, so only the wake-up explains a prompt
			// claim on the replica that handled it.
			time.Sleep(1200 * time.Millisecond)
			select {
			case got := <-onA:
				t.Fatalf("fetch returned while paused: %+v", got)
			case got := <-onB:
				t.Fatalf("fetch returned while paused: %+v", got)
			default:
			}
			resumed := time.Now()
			if w := request(ha, token, "POST", "/v1/queues/maint/resume", strings.NewReader("{}")); w.Code != 200 {
				t.Fatalf("resume: %d %s", w.Code, w.Body)
			}
			for name, done := range map[string]chan result{"resuming": onA, "other": onB} {
				limit := 2500 * time.Millisecond
				if name == "resuming" {
					limit = 500 * time.Millisecond
				}
				select {
				case got := <-done:
					if got.err != nil || got.lease == nil {
						t.Fatalf("%s replica: %+v %v", name, got.lease, got.err)
					}
					if elapsed := got.at.Sub(resumed); elapsed > limit {
						t.Fatalf("%s replica claimed %v after resume, want within %v", name, elapsed, limit)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("%s replica did not claim after resume", name)
				}
			}
		})
	}
}

// TestQueuePauseWithWorker runs the Go worker against a queue paused while
// one of its jobs runs: the running job finishes normally, other queues
// keep dispatching, new jobs wait, and resume releases them. Pause state
// shows in the client, queue list, and metrics.
func TestQueuePauseWithWorker(t *testing.T) {
	f := start(t)
	ctx := context.Background()
	admin, producer := f.client(t, "admin"), f.client(t, "producer")
	release := make(chan struct{})
	w, run := f.worker(t, "worker", worker.Options{
		Queues:      []worker.Queue{{Name: "maint"}, {Name: "other"}},
		Concurrency: 2,
	})
	worker.Handle(w, "block", func(ctx context.Context, job *worker.Job, _ struct{}) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	worker.Handle(w, "quick", func(context.Context, *worker.Job, struct{}) error { return nil })
	run()

	running, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "maint", Type: "block"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, admin, running.Job.ID, kiq.StateActive)
	stats, err := admin.PauseQueue(ctx, "maint")
	if err != nil || !stats.Paused || stats.PausedAt == nil {
		t.Fatalf("PauseQueue: %+v %v", stats, err)
	}
	waiting, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "maint", Type: "quick", UniqueKey: "waiting"})
	if err != nil || waiting.Job.State != kiq.StatePending {
		t.Fatalf("enqueue while paused: %+v %v", waiting, err)
	}
	if again, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "maint", Type: "quick", UniqueKey: "waiting"}); err != nil ||
		again.Created || again.Job.ID != waiting.Job.ID {
		t.Fatalf("unique enqueue while paused: %+v %v", again, err)
	}
	other, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "other", Type: "quick"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, admin, other.Job.ID, kiq.StateCompleted)
	close(release)
	waitFor(t, admin, running.Job.ID, kiq.StateCompleted)

	// Several worker fetch cycles pass without the waiting job being leased.
	time.Sleep(2500 * time.Millisecond)
	if job, err := admin.Get(ctx, waiting.Job.ID); err != nil || job.State != kiq.StatePending || job.Attempt != 0 {
		t.Fatalf("job leased from a paused queue: %+v %v", job, err)
	}
	if stats, err := admin.Queue(ctx, "maint"); err != nil || !stats.Paused || stats.Pending != 1 {
		t.Fatalf("Queue: %+v %v", stats, err)
	}
	queues, err := admin.Queues(ctx)
	if err != nil || len(queues) != 2 || !queues[0].Paused || queues[1].Paused {
		t.Fatalf("Queues: %+v %v", queues, err)
	}
	metrics := scrape(t, f.url)
	for _, want := range []string{"# TYPE kiq_queue_paused gauge", `kiq_queue_paused{queue="maint"} 1`, `kiq_queue_paused{queue="other"} 0`} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics lack %q:\n%s", want, metrics)
		}
	}

	if stats, err := admin.ResumeQueue(ctx, "maint"); err != nil || stats.Paused {
		t.Fatalf("ResumeQueue: %+v %v", stats, err)
	}
	if _, err := admin.ResumeQueue(ctx, "maint"); err != nil {
		t.Fatalf("repeated ResumeQueue: %v", err)
	}
	waitFor(t, admin, waiting.Job.ID, kiq.StateCompleted)
	if metrics := scrape(t, f.url); !strings.Contains(metrics, `kiq_queue_paused{queue="maint"} 0`) {
		t.Fatalf("metrics after resume:\n%s", metrics)
	}

	// The client reports the API's errors.
	if _, err := f.client(t, "producer").PauseQueue(ctx, "maint"); !client.IsCode(err, kiq.CodeForbidden) {
		t.Fatalf("producer PauseQueue: %v", err)
	}
	if _, err := admin.PauseQueue(ctx, "-bad"); !client.IsCode(err, kiq.CodeInvalidRequest) {
		t.Fatalf("invalid PauseQueue: %v", err)
	}
	var apiError *client.Error
	if _, err := f.client(t, "worker").Queue(ctx, "maint"); !errors.As(err, &apiError) || apiError.Status != http.StatusForbidden {
		t.Fatalf("worker Queue: %v", err)
	}
}

func scrape(t *testing.T, url string) string {
	t.Helper()
	request, _ := http.NewRequest(http.MethodGet, url+"/metrics", nil)
	request.Header.Set("Authorization", "Bearer "+tokens["admin"])
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	return string(body)
}

// TestPauseIsNotStopFetching checks that a per-queue pause leaves other
// queues fetchable on the same engine, unlike StopFetching.
func TestPauseIsNotStopFetching(t *testing.T) {
	ctx := context.Background()
	e := server.NewEngine(server.Config{Backend: memory.New()})
	if _, err := e.PauseQueue(ctx, "bad name"); !errors.As(err, new(*server.InvalidError)) {
		t.Fatalf("PauseQueue with an invalid name: %v", err)
	}
	if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "other", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.PauseQueue(ctx, "maint"); err != nil {
		t.Fatal(err)
	}
	if lease, err := e.Fetch(ctx, "w", kiq.FetchRequest{Queues: []string{"maint", "other"}}); err != nil || lease == nil {
		t.Fatalf("Fetch with one queue paused: %+v %v", lease, err)
	}
}
