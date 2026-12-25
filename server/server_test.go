package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/bigpod98/GoQueueKiq/worker"
)

var tokens = map[string]string{
	"admin":      strings.Repeat("a", 32),
	"producer":   strings.Repeat("p", 32),
	"worker":     strings.Repeat("w", 32),
	"restricted": strings.Repeat("r", 32),
	"other":      strings.Repeat("o", 32),
}

type fixture struct {
	url    string
	engine *server.Engine
	ctx    context.Context
}

func start(t *testing.T) *fixture {
	t.Helper()
	file := fmt.Sprintf(`{"credentials": [
		{"id": "admin", "tokenSha256": %q, "roles": ["admin"]},
		{"id": "producer", "tokenSha256": %q, "roles": ["producer"]},
		{"id": "worker", "tokenSha256": %q, "roles": ["worker"]},
		{"id": "restricted", "tokenSha256": %q, "roles": ["producer", "worker"], "queues": ["media.*", "exact"]},
		{"id": "other", "tokenSha256": %q, "roles": ["worker"]}
	]}`, server.HashToken(tokens["admin"]), server.HashToken(tokens["producer"]), server.HashToken(tokens["worker"]),
		server.HashToken(tokens["restricted"]), server.HashToken(tokens["other"]))
	credentials, err := server.ParseCredentials([]byte(file))
	if err != nil {
		t.Fatal(err)
	}
	engine := server.NewEngine(server.Config{Backend: memory.New(), TickInterval: 50 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	go engine.Run(ctx)
	httpServer := httptest.NewServer(server.NewHandler(engine, credentials, nil))
	t.Cleanup(func() {
		cancel()
		httpServer.Close()
	})
	return &fixture{url: httpServer.URL, engine: engine, ctx: ctx}
}

func (f *fixture) client(t *testing.T, name string) *client.Client {
	t.Helper()
	c, err := client.New(f.url, tokens[name], client.Options{AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (f *fixture) worker(t *testing.T, name string, options worker.Options) (*worker.Worker, func()) {
	t.Helper()
	options.Client = f.client(t, name)
	if options.Queues == nil {
		options.Queues = []worker.Queue{{Name: "default"}}
	}
	options.WaitSeconds = 1
	options.LeaseSeconds = cmp(options.LeaseSeconds, kiq.MinLeaseSeconds)
	w, err := worker.New(options)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	return w, func() {
		go func() { _ = w.Run(ctx); close(done) }()
		t.Cleanup(func() { cancel(); <-done })
	}
}

func cmp(value, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}

func waitFor(t *testing.T, c *client.Client, id string, state kiq.State) kiq.Job {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		job, err := c.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if job.State == state {
			return job
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s is %q, want %q (last error %+v)", id, job.State, state, job.LastError)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type resizeArgs struct {
	AssetID string `json:"assetId"`
}

func TestProcessJob(t *testing.T) {
	f := start(t)
	producer := f.client(t, "producer")
	var seen atomic.Value
	w, run := f.worker(t, "worker", worker.Options{Concurrency: 2})
	worker.Handle(w, "resize", func(ctx context.Context, job *worker.Job, args resizeArgs) error {
		seen.Store(args.AssetID)
		job.Progress(0.5, "halfway")
		return nil
	})
	run()
	response, err := producer.EnqueueJSON(context.Background(), "default", "resize", resizeArgs{AssetID: "a1"}, kiq.EnqueueRequest{UniqueKey: "asset:a1"})
	if err != nil || !response.Created || response.Job.State != kiq.StatePending {
		t.Fatalf("Enqueue: %+v %v", response, err)
	}
	job := waitFor(t, producer, response.Job.ID, kiq.StateCompleted)
	if seen.Load() != "a1" || job.Attempt != 1 || job.WorkerID != "worker" || job.Instance == "" {
		t.Fatalf("completed job: %+v, seen %v", job, seen.Load())
	}
	again, err := producer.EnqueueJSON(context.Background(), "default", "resize", resizeArgs{AssetID: "a1"}, kiq.EnqueueRequest{UniqueKey: "asset:a1"})
	if err != nil || !again.Created {
		t.Fatalf("a finished job kept its unique key: %+v %v", again, err)
	}
	waitFor(t, producer, again.Job.ID, kiq.StateCompleted)
}

func TestUniqueEnqueue(t *testing.T) {
	f := start(t)
	producer := f.client(t, "producer")
	ctx := context.Background()
	first, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: "k"})
	if err != nil || !first.Created {
		t.Fatal(first, err)
	}
	second, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: "k"})
	if err != nil || second.Created || second.Job.ID != first.Job.ID {
		t.Fatalf("duplicate: %+v %v", second, err)
	}
	held, err := producer.GetByUniqueKey(ctx, "k")
	if err != nil || held.ID != first.Job.ID {
		t.Fatal(held, err)
	}
	if string(held.Args) != "null" {
		t.Fatalf("args %s", held.Args)
	}
}

func TestRetryThenSucceed(t *testing.T) {
	f := start(t)
	producer := f.client(t, "producer")
	var calls atomic.Int32
	w, run := f.worker(t, "worker", worker.Options{})
	w.Handle("flaky", func(ctx context.Context, job *worker.Job) error {
		if calls.Add(1) < 3 {
			return worker.RetryAfter("not_yet", time.Millisecond, errors.New("try again"))
		}
		return nil
	})
	run()
	response, err := producer.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "default", Type: "flaky"})
	if err != nil {
		t.Fatal(err)
	}
	job := waitFor(t, producer, response.Job.ID, kiq.StateCompleted)
	if job.Attempt != 3 || job.LastError == nil || job.LastError.Code != "not_yet" || job.LastError.Attempt != 2 {
		t.Fatalf("job: %+v %+v", job, job.LastError)
	}
}

func TestDeferThenSucceed(t *testing.T) {
	f := start(t)
	producer, admin := f.client(t, "producer"), f.client(t, "admin")
	var calls atomic.Int32
	w, run := f.worker(t, "worker", worker.Options{})
	w.Handle("gated", func(ctx context.Context, job *worker.Job) error {
		if calls.Add(1) < 3 {
			return worker.Defer("attempt_active", time.Second, errors.New("previous attempt still running"))
		}
		return nil
	})
	run()
	ctx := context.Background()
	response, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "default", Type: "gated", MaxAttempts: 1, MaxDeferrals: 2})
	if err != nil || response.Job.MaxDeferrals != 2 {
		t.Fatalf("Enqueue: %+v %v", response.Job, err)
	}
	deferred := waitFor(t, producer, response.Job.ID, kiq.StateDeferred)
	if deferred.Attempt != 0 || deferred.Deferrals != 1 || deferred.LastError != nil || deferred.LastDeferral == nil ||
		deferred.LastDeferral.Code != "attempt_active" || deferred.LastDeferral.Message != "previous attempt still running" ||
		time.Until(deferred.RunAt) <= 0 || time.Until(deferred.RunAt) > time.Second {
		t.Fatalf("deferred job: %+v %+v", deferred, deferred.LastDeferral)
	}
	job := waitFor(t, producer, response.Job.ID, kiq.StateCompleted)
	if job.Attempt != 1 || job.Deferrals != 2 || job.LastError != nil {
		t.Fatalf("completed job: %+v", job)
	}
	stats, err := admin.Stats(ctx)
	if err != nil || stats.Deferred != 2 || stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("Stats: %+v %v", stats, err)
	}

	calls.Store(0)
	exhausted, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "default", Type: "gated", MaxDeferrals: 1})
	if err != nil {
		t.Fatal(err)
	}
	dead := waitFor(t, producer, exhausted.Job.ID, kiq.StateDead)
	if dead.Attempt != 1 || dead.Deferrals != 2 || dead.LastError == nil || dead.LastError.Code != "attempt_active" ||
		!strings.Contains(dead.LastError.Message, "previous attempt still running") {
		t.Fatalf("dead job: %+v %+v", dead, dead.LastError)
	}
	retried, err := admin.Retry(ctx, exhausted.Job.ID)
	if err != nil || retried.Deferrals != 0 || retried.Attempt != 0 {
		t.Fatalf("Retry: %+v %v", retried, err)
	}
}

func TestDeferProtocol(t *testing.T) {
	f := start(t)
	ctx := context.Background()
	producer, owner, other := f.client(t, "producer"), f.client(t, "worker"), f.client(t, "other")
	if _, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	lease, err := owner.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}})
	if err != nil || lease == nil {
		t.Fatalf("Fetch: %+v %v", lease, err)
	}
	if _, err := other.Defer(ctx, lease.Job.ID, lease.LeaseID, kiq.DeferRequest{Code: "api_unavailable"}); !client.IsCode(err, kiq.CodeLeaseLost) {
		t.Fatalf("another worker's deferral: %v", err)
	}
	for _, request := range []kiq.DeferRequest{{Code: "Bad Code"}, {Code: "ok", DeferInSeconds: -1}, {Code: "ok", Message: strings.Repeat("x", 1001)}} {
		if _, err := owner.Defer(ctx, lease.Job.ID, lease.LeaseID, request); !client.IsCode(err, kiq.CodeInvalidRequest) {
			t.Fatalf("Defer %+v: %v", request, err)
		}
	}
	state, err := owner.Defer(ctx, lease.Job.ID, lease.LeaseID, kiq.DeferRequest{Code: "api_unavailable", DeferInSeconds: 3600})
	if err != nil || state != kiq.StateDeferred {
		t.Fatalf("Defer: %v %v", state, err)
	}
	if state, err := owner.Defer(ctx, lease.Job.ID, lease.LeaseID, kiq.DeferRequest{Code: "api_unavailable"}); err != nil || state != kiq.StateDeferred {
		t.Fatalf("repeated Defer: %v %v", state, err)
	}
	if _, err := owner.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, kiq.HeartbeatRequest{LeaseSeconds: 60}); !client.IsCode(err, kiq.CodeLeaseLost) {
		t.Fatalf("heartbeat after Defer: %v", err)
	}
	job, err := producer.Get(ctx, lease.Job.ID)
	if err != nil || job.State != kiq.StateDeferred || job.Attempt != 0 || job.Deferrals != 1 || job.MaxDeferrals != kiq.DefaultMaxDeferrals ||
		time.Until(job.RunAt) < 59*time.Minute {
		t.Fatalf("deferred job: %+v %v", job, err)
	}
	list, err := producer.List(ctx, client.ListOptions{State: kiq.StateDeferred})
	if err != nil || len(list.Jobs) != 1 {
		t.Fatalf("List deferred: %+v %v", list, err)
	}
	cancelled, err := producer.Cancel(ctx, lease.Job.ID)
	if err != nil || cancelled.State != kiq.StateCancelled {
		t.Fatalf("Cancel deferred: %+v %v", cancelled, err)
	}
}

func TestPermanentFailure(t *testing.T) {
	f := start(t)
	admin := f.client(t, "admin")
	w, run := f.worker(t, "worker", worker.Options{})
	worker.Handle(w, "strict", func(ctx context.Context, job *worker.Job, args resizeArgs) error { return nil })
	w.Handle("broken", func(ctx context.Context, job *worker.Job) error {
		return worker.Permanent("unsupported_input", errors.New("no streams"))
	})
	run()
	ctx := context.Background()
	broken, err := admin.Enqueue(ctx, kiq.EnqueueRequest{Queue: "default", Type: "broken"})
	if err != nil {
		t.Fatal(err)
	}
	job := waitFor(t, admin, broken.Job.ID, kiq.StateDead)
	if job.LastError == nil || job.LastError.Code != "unsupported_input" || job.LastError.Message != "no streams" {
		t.Fatalf("dead job: %+v", job.LastError)
	}
	malformed, err := admin.Enqueue(ctx, kiq.EnqueueRequest{Queue: "default", Type: "strict", Args: json.RawMessage(`[1]`)})
	if err != nil {
		t.Fatal(err)
	}
	if job := waitFor(t, admin, malformed.Job.ID, kiq.StateDead); job.LastError.Code != "invalid_args" {
		t.Fatalf("malformed args: %+v", job.LastError)
	}
	retried, err := admin.Retry(ctx, broken.Job.ID)
	if err != nil || retried.State != kiq.StatePending || retried.Attempt != 0 {
		t.Fatalf("Retry: %+v %v", retried, err)
	}
	waitFor(t, admin, broken.Job.ID, kiq.StateDead)
	if err := admin.Delete(ctx, broken.Job.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Get(ctx, broken.Job.ID); !client.IsCode(err, kiq.CodeNotFound) {
		t.Fatalf("deleted job: %v", err)
	}
}

func TestCancelRunningJob(t *testing.T) {
	f := start(t)
	producer := f.client(t, "producer")
	started := make(chan struct{})
	var cause atomic.Value
	w, run := f.worker(t, "worker", worker.Options{})
	w.Handle("long", func(ctx context.Context, job *worker.Job) error {
		close(started)
		<-ctx.Done()
		cause.Store(context.Cause(ctx))
		return ctx.Err()
	})
	run()
	response, err := producer.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "default", Type: "long"})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	job, err := producer.Cancel(context.Background(), response.Job.ID)
	if err != nil || job.State != kiq.StateActive || !job.CancelRequested {
		t.Fatalf("Cancel: %+v %v", job, err)
	}
	// The worker learns of the cancellation from its next heartbeat, which
	// comes a third of the 15-second minimum lease after it started.
	job = waitFor(t, producer, response.Job.ID, kiq.StateCancelled)
	if !errors.Is(cause.Load().(error), worker.ErrCancelled) || job.LastError.Code != kiq.FailureCancelled {
		t.Fatalf("cause %v, last error %+v", cause.Load(), job.LastError)
	}
}

func TestTimeoutAndShutdown(t *testing.T) {
	f := start(t)
	producer := f.client(t, "producer")
	w, run := f.worker(t, "worker", worker.Options{ShutdownTimeout: 100 * time.Millisecond})
	w.Handle("slow", func(ctx context.Context, job *worker.Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	run()
	response, err := producer.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "default", Type: "slow", TimeoutSeconds: 1, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if job := waitFor(t, producer, response.Job.ID, kiq.StateDead); job.LastError.Code != "timeout" {
		t.Fatalf("timed out job: %+v", job.LastError)
	}

	// Run this worker directly, so the test controls when it stops.
	stopped, _ := f.worker(t, "other", worker.Options{ShutdownTimeout: 100 * time.Millisecond, Queues: []worker.Queue{{Name: "stop"}}})
	running := make(chan struct{})
	stopped.Handle("slow", func(ctx context.Context, job *worker.Job) error {
		close(running)
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = stopped.Run(ctx); close(done) }()
	response, err = producer.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "stop", Type: "slow"})
	if err != nil {
		t.Fatal(err)
	}
	<-running
	cancel()
	<-done
	// worker_stopped retries immediately, so the next tick makes it pending.
	job := waitFor(t, producer, response.Job.ID, kiq.StatePending)
	if job.LastError == nil || job.LastError.Code != "worker_stopped" || job.Attempt != 1 {
		t.Fatalf("job after shutdown: %+v %+v", job, job.LastError)
	}
}

func TestRequirementsRouting(t *testing.T) {
	f := start(t)
	producer := f.client(t, "producer")
	var cpu, gpu atomic.Int32
	plain, runPlain := f.worker(t, "worker", worker.Options{})
	plain.Handle("encode", func(ctx context.Context, job *worker.Job) error { cpu.Add(1); return nil })
	nvenc, runNVENC := f.worker(t, "other", worker.Options{Labels: map[string]string{"encoder": "nvenc"}})
	nvenc.Handle("encode", func(ctx context.Context, job *worker.Job) error { gpu.Add(1); return nil })
	runPlain()
	runNVENC()
	var ids []string
	for range 5 {
		response, err := producer.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "default", Type: "encode", Requires: map[string]string{"encoder": "nvenc"}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, response.Job.ID)
	}
	for _, id := range ids {
		if job := waitFor(t, producer, id, kiq.StateCompleted); job.WorkerID != "other" {
			t.Fatalf("job ran on %s", job.WorkerID)
		}
	}
	if cpu.Load() != 0 || gpu.Load() != 5 {
		t.Fatalf("cpu %d gpu %d", cpu.Load(), gpu.Load())
	}
}

func TestLeaseProtocol(t *testing.T) {
	f := start(t)
	ctx := context.Background()
	producer, owner, other := f.client(t, "producer"), f.client(t, "worker"), f.client(t, "other")
	response, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t"})
	if err != nil {
		t.Fatal(err)
	}
	empty, err := owner.Fetch(ctx, kiq.FetchRequest{Queues: []string{"elsewhere"}})
	if err != nil || empty != nil {
		t.Fatalf("Fetch from empty queue: %+v %v", empty, err)
	}
	lease, err := owner.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}, LeaseSeconds: 30})
	if err != nil || lease == nil || lease.Job.ID != response.Job.ID || lease.HeartbeatSeconds != 7 {
		t.Fatalf("Fetch: %+v %v", lease, err)
	}
	if _, err := other.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, kiq.HeartbeatRequest{LeaseSeconds: 60}); !client.IsCode(err, kiq.CodeLeaseLost) {
		t.Fatalf("another worker's heartbeat: %v", err)
	}
	progress := 0.25
	beat, err := owner.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, kiq.HeartbeatRequest{LeaseSeconds: 60, Progress: &progress, Message: "quarter"})
	if err != nil || beat.Cancel {
		t.Fatal(beat, err)
	}
	job, err := producer.Get(ctx, lease.Job.ID)
	if err != nil || job.Progress == nil || job.Progress.Fraction != 0.25 || job.Progress.Message != "quarter" {
		t.Fatalf("progress: %+v %v", job.Progress, err)
	}
	raw, err := json.Marshal(job)
	if err != nil || strings.Contains(string(raw), lease.LeaseID) {
		t.Fatalf("job JSON exposes the lease ID: %s", raw)
	}
	bad := 2.0
	if _, err := owner.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, kiq.HeartbeatRequest{LeaseSeconds: 60, Progress: &bad}); !client.IsCode(err, kiq.CodeInvalidRequest) {
		t.Fatalf("invalid progress: %v", err)
	}
	if err := owner.Complete(ctx, lease.Job.ID, lease.LeaseID); err != nil {
		t.Fatal(err)
	}
	if err := owner.Complete(ctx, lease.Job.ID, lease.LeaseID); err != nil {
		t.Fatalf("repeated Complete: %v", err)
	}
	if _, err := owner.Fail(ctx, lease.Job.ID, lease.LeaseID, kiq.FailRequest{Code: "late"}); !client.IsCode(err, kiq.CodeLeaseLost) {
		t.Fatalf("Fail after Complete: %v", err)
	}
}

func TestAuthorization(t *testing.T) {
	f := start(t)
	ctx := context.Background()
	producer, workerClient, restricted, admin := f.client(t, "producer"), f.client(t, "worker"), f.client(t, "restricted"), f.client(t, "admin")
	if _, err := workerClient.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t"}); !client.IsCode(err, kiq.CodeForbidden) {
		t.Fatalf("worker enqueue: %v", err)
	}
	if _, err := producer.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}}); !client.IsCode(err, kiq.CodeForbidden) {
		t.Fatalf("producer fetch: %v", err)
	}
	if _, err := producer.Stats(ctx); !client.IsCode(err, kiq.CodeForbidden) {
		t.Fatalf("producer stats: %v", err)
	}
	if _, err := restricted.Enqueue(ctx, kiq.EnqueueRequest{Queue: "other", Type: "t"}); !client.IsCode(err, kiq.CodeForbidden) {
		t.Fatalf("restricted enqueue elsewhere: %v", err)
	}
	for _, queue := range []string{"media.preview", "exact"} {
		if _, err := restricted.Enqueue(ctx, kiq.EnqueueRequest{Queue: queue, Type: "t"}); err != nil {
			t.Fatalf("restricted enqueue to %s: %v", queue, err)
		}
	}
	hidden, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "private", Type: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restricted.Get(ctx, hidden.Job.ID); !client.IsCode(err, kiq.CodeNotFound) {
		t.Fatalf("restricted get elsewhere: %v", err)
	}
	if _, err := restricted.Cancel(ctx, hidden.Job.ID); !client.IsCode(err, kiq.CodeNotFound) {
		t.Fatalf("restricted cancel elsewhere: %v", err)
	}
	if _, err := restricted.List(ctx, client.ListOptions{State: kiq.StatePending}); !client.IsCode(err, kiq.CodeForbidden) {
		t.Fatalf("restricted list everything: %v", err)
	}
	if list, err := restricted.List(ctx, client.ListOptions{State: kiq.StatePending, Queue: "exact"}); err != nil || len(list.Jobs) != 1 {
		t.Fatalf("restricted list: %+v %v", list, err)
	}
	if _, err := restricted.Fetch(ctx, kiq.FetchRequest{Queues: []string{"media.preview", "private"}}); !client.IsCode(err, kiq.CodeForbidden) {
		t.Fatalf("restricted fetch elsewhere: %v", err)
	}
	unknown, err := client.New(f.url, strings.Repeat("x", 32), client.Options{AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unknown.Get(ctx, hidden.Job.ID); !client.IsCode(err, kiq.CodeUnauthorized) {
		t.Fatalf("unknown token: %v", err)
	}
	if _, err := admin.Stats(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestValidationAndObservability(t *testing.T) {
	f := start(t)
	ctx := context.Background()
	admin := f.client(t, "admin")
	for _, request := range []kiq.EnqueueRequest{
		{Queue: "bad queue", Type: "t"},
		{Queue: "q", Type: ""},
		{Queue: "q", Type: "t", Requires: map[string]string{"k": "bad value"}},
		{Queue: "q", Type: "t", MaxAttempts: -1},
		{Queue: "q", Type: "t", MaxDeferrals: kiq.MaxMaxDeferrals + 1},
	} {
		if _, err := admin.Enqueue(ctx, request); !client.IsCode(err, kiq.CodeInvalidRequest) {
			t.Fatalf("Enqueue %+v: %v", request, err)
		}
	}
	for _, body := range []string{
		`{"queue": "q", "type": "t", "args": {"a": }}`,
		`{"queue": "q", "type": "t", "unknown": 1}`,
		`{"queue": "q", "type": "t"} {}`,
	} {
		request, _ := http.NewRequest(http.MethodPost, f.url+"/v1/jobs", strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+tokens["admin"])
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusBadRequest {
			t.Fatalf("POST %s: %d", body, response.StatusCode)
		}
	}
	runAt := time.Now().Add(time.Hour)
	scheduled, err := admin.Enqueue(ctx, kiq.EnqueueRequest{Queue: "later", Type: "t", RunAt: &runAt})
	if err != nil || scheduled.Job.State != kiq.StateScheduled {
		t.Fatalf("scheduled: %+v %v", scheduled, err)
	}
	if _, err := admin.Enqueue(ctx, kiq.EnqueueRequest{Queue: "now", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Fetch(ctx, kiq.FetchRequest{Queues: []string{"none"}, Instance: "probe", Concurrency: 3}); err != nil {
		t.Fatal(err)
	}
	queues, err := admin.Queues(ctx)
	if err != nil || len(queues) != 2 || queues[1].Name != "now" || queues[1].Pending != 1 {
		t.Fatalf("Queues: %+v %v", queues, err)
	}
	workers, err := admin.Workers(ctx)
	if err != nil || len(workers) != 1 || workers[0].Instance != "probe" || workers[0].Concurrency != 3 {
		t.Fatalf("Workers: %+v %v", workers, err)
	}
	request, _ := http.NewRequest(http.MethodGet, f.url+"/metrics", nil)
	request.Header.Set("Authorization", "Bearer "+tokens["admin"])
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	for _, want := range []string{`kiq_jobs{state="scheduled"} 1`, `kiq_jobs{state="deferred"} 0`, "kiq_deferred_total 0", "kiq_quarantined_jobs 0", `kiq_queue_pending{queue="now"} 1`, "kiq_workers 1"} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("metrics lack %q:\n%s", want, body)
		}
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		response, err := http.Get(f.url + path)
		if err != nil || response.StatusCode != http.StatusNoContent {
			t.Fatalf("%s: %v %v", path, response.StatusCode, err)
		}
		response.Body.Close()
	}
}

func TestHeartbeatRequiresExplicitDurationAndHasRecoveryMargin(t *testing.T) {
	f := start(t)
	owner := f.client(t, "worker")
	producer := f.client(t, "producer")
	ctx := context.Background()
	for _, seconds := range []int{15, 60, 600} {
		t.Run(fmt.Sprint(seconds), func(t *testing.T) {
			if _, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t"}); err != nil {
				t.Fatal(err)
			}
			lease, err := owner.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}, LeaseSeconds: seconds})
			if err != nil || lease == nil {
				t.Fatalf("claim: %+v %v", lease, err)
			}
			interval := time.Duration(lease.HeartbeatSeconds) * time.Second
			if interval != time.Duration(seconds/4)*time.Second {
				t.Fatalf("unsafe advertised cadence: %v", interval)
			}
			// Misses at I and 2I still leave room for the third request's timeout
			// (I/2) and at least another I/2 of latency before strict expiry.
			if margin := time.Duration(seconds)*time.Second - 3*interval - interval/2; margin < interval/2 {
				t.Fatalf("margin: %v", margin)
			}
			if _, err := owner.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, kiq.HeartbeatRequest{}); !client.IsCode(err, kiq.CodeInvalidRequest) {
				t.Fatalf("omitted duration silently changed lease: %v", err)
			}
			beat, err := owner.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, kiq.HeartbeatRequest{LeaseSeconds: seconds})
			if err != nil || time.Until(beat.Deadline) < time.Duration(seconds-1)*time.Second {
				t.Fatalf("renewal: %+v %v", beat, err)
			}
			if err := owner.Complete(ctx, lease.Job.ID, lease.LeaseID); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCancelBeforeComplete(t *testing.T) {
	f := start(t)
	ctx := context.Background()
	producer, owner := f.client(t, "producer"), f.client(t, "worker")
	response, err := producer.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: "cancel-complete"})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := owner.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}, LeaseSeconds: 60})
	if err != nil || lease == nil {
		t.Fatalf("Fetch: %+v %v", lease, err)
	}
	if _, err := producer.Cancel(ctx, response.Job.ID); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := owner.Complete(ctx, lease.Job.ID, lease.LeaseID); !client.IsCode(err, kiq.CodeCancellationRequested) || client.IsLeaseLost(err) {
			t.Fatalf("Complete after Cancel: %v", err)
		}
	}
	job, err := producer.Get(ctx, response.Job.ID)
	if err != nil || job.State != kiq.StateActive || !job.CancelRequested {
		t.Fatalf("Get after rejection: %+v %v", job, err)
	}
	beat, err := owner.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, kiq.HeartbeatRequest{LeaseSeconds: 60})
	if err != nil || !beat.Cancel {
		t.Fatalf("Heartbeat: %+v %v", beat, err)
	}
	for range 2 {
		result, err := owner.Fail(ctx, lease.Job.ID, lease.LeaseID, kiq.FailRequest{Code: "cancelled"})
		if err != nil || result != kiq.StateCancelled {
			t.Fatalf("Fail: %+v %v", result, err)
		}
	}
}
