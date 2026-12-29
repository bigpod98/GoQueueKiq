package server_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/bigpod98/GoQueueKiq/worker"
)

func mustLocalClient(t *testing.T, engine *server.Engine, id string) *server.LocalClient {
	t.Helper()
	c, err := server.NewLocalClient(engine, id)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestLocalClientConfiguration(t *testing.T) {
	for _, store := range []backend.Backend{nil, (*memory.Backend)(nil)} {
		if _, err := server.NewLocalClient(server.NewEngine(server.Config{Backend: store}), "local"); err == nil {
			t.Fatal("accepted missing backend")
		}
	}
	if _, err := server.NewLocalClient(nil, "local"); err == nil {
		t.Fatal("accepted missing engine")
	}
	engine := server.NewEngine(server.Config{Backend: memory.New()})
	for _, id := range []string{"", "x/y", strings.Repeat("x", 129)} {
		if _, err := server.NewLocalClient(engine, id); err == nil {
			t.Fatalf("accepted ID %q", id)
		}
	}
	for _, c := range []worker.Client{nil, (*client.Client)(nil), (*server.LocalClient)(nil)} {
		if _, err := worker.New(worker.Options{Client: c, Queues: []worker.Queue{{Name: "q"}}}); err == nil {
			t.Fatalf("accepted nil %T", c)
		}
	}
}

func TestLocalLeaseOwnership(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	e := server.NewEngine(server.Config{Backend: memory.New(), Now: func() time.Time { return now }})
	a, b := mustLocalClient(t, e, "a"), mustLocalClient(t, e, "b")
	req := kiq.EnqueueRequest{Queue: "q", Type: "task", UniqueKey: "one"}
	first, err := a.Enqueue(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	id := first.Job.ID
	start := time.Now()
	lease, err := a.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}, Instance: "one"})
	if err != nil || lease == nil {
		t.Fatalf("claim: %v", err)
	}
	budget := kiq.DefaultLeaseSeconds*time.Second - time.Millisecond
	if lease.LocalDeadline.Before(start.Add(budget)) || lease.LocalDeadline.After(time.Now().Add(budget)) || !lease.Deadline.Equal(now.Add(kiq.DefaultLeaseSeconds*time.Second)) {
		t.Fatal("wrong local or engine lease deadline")
	}
	token := lease.LeaseID
	if token == "" || lease.Job.LeaseID != token || lease.Job.WorkerID != "a" {
		t.Fatal("missing lease identity")
	}
	heartbeat := kiq.HeartbeatRequest{LeaseSeconds: 15}
	_, hbErr := b.Heartbeat(ctx, id, token, heartbeat)
	_, failErr := b.Fail(ctx, id, token, kiq.FailRequest{Code: "failure"})
	_, deferErr := b.Defer(ctx, id, token, kiq.DeferRequest{Code: "later"})
	for _, err := range []error{hbErr, failErr, deferErr, b.Complete(ctx, id, token), a.Complete(ctx, id, "wrong")} {
		if !client.IsLeaseLost(err) || client.Temporary(err) {
			t.Fatalf("wrong holder or token: %v", err)
		}
	}
	hb, err := a.Heartbeat(ctx, id, token, heartbeat)
	if err != nil || hb.Stale || !hb.Deadline.Equal(now.Add(15*time.Second)) {
		t.Fatalf("renew: %v %v", hb, err)
	}
	if hb, err = a.Heartbeat(ctx, id, token, heartbeat); err != nil || !hb.Stale {
		t.Fatalf("stale: %v %v", hb, err)
	}
	check := func(job kiq.Job, err error) {
		t.Helper()
		if err != nil || job.ID != id || job.LeaseID != "" {
			t.Fatalf("job missing or revealed a lease: %v", err)
		}
	}
	check(b.Get(ctx, id))
	check(b.GetByUniqueKey(ctx, "one"))
	duplicate, err := b.Enqueue(ctx, req)
	check(duplicate.Job, err)
	list, err := b.List(ctx, client.ListOptions{State: kiq.StateActive})
	if err != nil || len(list.Jobs) != 1 {
		t.Fatalf("list: %v", err)
	}
	check(list.Jobs[0], nil)
	check(b.Cancel(ctx, id))
	if err := a.Complete(ctx, id, token); !client.IsCode(err, kiq.CodeCancellationRequested) || client.IsLeaseLost(err) {
		t.Fatalf("completion race: %v", err)
	}
	for range 2 {
		if state, err := a.Fail(ctx, id, token, kiq.FailRequest{Code: kiq.FailureCancelled}); err != nil || state != kiq.StateCancelled {
			t.Fatalf("settle or replay: %v %v", state, err)
		}
	}
	check(b.Retry(ctx, id))
	if err := b.Delete(ctx, id); !client.IsCode(err, kiq.CodeNotTerminal) {
		t.Fatalf("delete: %v", err)
	}
	check(b.Cancel(ctx, id))
	if err := b.Delete(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := a.Complete(ctx, id, token); !client.IsCode(err, kiq.CodeNotFound) || !client.IsLeaseLost(err) {
		t.Fatalf("absent job: %v", err)
	}
}

type unavailableStore struct{ backend.Backend }

func (s unavailableStore) Complete(_ context.Context, ref backend.LeaseRef, _ time.Time) error {
	return fmt.Errorf("private backend diagnostic %s", ref.LeaseID)
}

type invalidArgs struct{}

func (invalidArgs) MarshalJSON() ([]byte, error) { return nil, context.DeadlineExceeded }

func TestLocalClientErrorsAndShutdown(t *testing.T) {
	ctx := t.Context()
	e := server.NewEngine(server.Config{Backend: unavailableStore{memory.New()}})
	c := mustLocalClient(t, e, "local")
	if _, err := c.Enqueue(ctx, kiq.EnqueueRequest{}); !client.IsCode(err, kiq.CodeInvalidRequest) || client.Temporary(err) {
		t.Fatalf("validation: %v", err)
	}
	if _, err := c.EnqueueJSON(ctx, "q", "task", invalidArgs{}, kiq.EnqueueRequest{}); !errors.Is(err, context.DeadlineExceeded) || client.Temporary(err) {
		t.Fatalf("marshaling: %v", err)
	}
	err := c.Complete(ctx, "id", "private-token")
	if !client.Temporary(err) || !client.IsCode(err, kiq.CodeUnavailable) || strings.Contains(err.Error(), "private") {
		t.Fatal("backend failure not classified or redacted")
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.Enqueue(stopped, kiq.EnqueueRequest{Queue: "q", Type: "task"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled enqueue: %v", err)
	}
	if q, err := c.Queue(ctx, "q"); err != nil || q.Pending != 0 {
		t.Fatal("cancelled enqueue mutated storage")
	}
	e.StopFetching()
	if _, err := c.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}}); !errors.Is(err, context.Canceled) || client.Temporary(err) {
		t.Fatalf("stopped fetch: %v", err)
	}
}

func TestLocalClientPausedQueue(t *testing.T) {
	ctx := t.Context()
	var logs bytes.Buffer
	c := mustLocalClient(t, server.NewEngine(server.Config{Backend: memory.New(), Log: slog.New(slog.NewTextHandler(&logs, nil))}), "embedded")
	if q, err := c.PauseQueue(ctx, "q"); err != nil || !q.Paused {
		t.Fatalf("pause: %v %v", q, err)
	}
	if _, err := c.EnqueueJSON(ctx, "q", "task", 1, kiq.EnqueueRequest{}); err != nil {
		t.Fatal(err)
	}
	request := kiq.FetchRequest{Queues: []string{"q"}}
	if lease, err := c.Fetch(ctx, request); err != nil || lease != nil {
		t.Fatalf("paused fetch: %v", err)
	}
	if qs, err := c.Queues(ctx); err != nil || len(qs) != 1 || qs[0].Pending != 1 {
		t.Fatalf("queues: %v %v", qs, err)
	}
	if q, err := c.ResumeQueue(ctx, "q"); err != nil || q.Paused {
		t.Fatalf("resume: %v %v", q, err)
	}
	for _, action := range []string{"queue paused", "queue resumed"} {
		if !strings.Contains(logs.String(), action+`" queue=q workerId=embedded`) {
			t.Fatalf("missing pause or resume log: %s", &logs)
		}
	}
	lease, err := c.Fetch(ctx, request)
	if err != nil || lease == nil {
		t.Fatalf("claim: %v", err)
	}
	if ws, err := c.Workers(ctx); err != nil || len(ws) != 1 || ws[0].Active != 1 {
		t.Fatalf("workers: %v %v", ws, err)
	}
	if state, err := c.Defer(ctx, lease.Job.ID, lease.LeaseID, kiq.DeferRequest{Code: "busy"}); err != nil || state != kiq.StateDeferred {
		t.Fatalf("defer: %v %v", state, err)
	}
	if stats, err := c.Stats(ctx); err != nil || stats.Deferred != 1 {
		t.Fatalf("stats: %v %v", stats, err)
	}
}

type cancellingPresence struct {
	backend.Backend
	stop context.CancelFunc
}

func (s cancellingPresence) RecordWorker(context.Context, kiq.WorkerInfo) error {
	s.stop()
	return nil
}

func TestLocalCancelBeforeClaim(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	e := server.NewEngine(server.Config{Backend: cancellingPresence{memory.New(), stop}})
	c := mustLocalClient(t, e, "local")
	if _, err := c.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "task"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled fetch: %v", err)
	}
	if q, err := c.Queue(t.Context(), "q"); err != nil || q.Pending != 1 {
		t.Fatal("cancelled fetch claimed a job")
	}
}

func TestLocalRequestFailureLogging(t *testing.T) {
	ctx := t.Context()
	var logs bytes.Buffer
	now := time.Now()
	e := server.NewEngine(server.Config{Backend: unavailableStore{memory.New()}, Log: slog.New(slog.NewTextHandler(&logs, nil)), Now: func() time.Time { return now }})
	c := mustLocalClient(t, e, "local")
	if _, err := c.Get(ctx, "missing"); !client.IsCode(err, kiq.CodeNotFound) {
		t.Fatal(err)
	}
	if _, err := c.Enqueue(ctx, kiq.EnqueueRequest{}); !client.IsCode(err, kiq.CodeInvalidRequest) {
		t.Fatal(err)
	}
	if logs.Len() != 0 {
		t.Fatalf("logged expected API errors: %s", &logs)
	}
	if err := c.Complete(ctx, "job", "lease-secret"); !client.IsCode(err, kiq.CodeUnavailable) {
		t.Fatal(err)
	}
	if got := logs.String(); !strings.Contains(got, "operation=Complete") || !strings.Contains(got, "private backend diagnostic [redacted]") || strings.Contains(got, "lease-secret") {
		t.Fatal("missing or unredacted storage diagnostic")
	}
	if _, err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	now = now.Add(-25 * time.Hour)
	_, enqueueErr := c.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "task"})
	_, fetchErr := c.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}})
	for _, err := range []error{enqueueErr, fetchErr} {
		if !client.IsCode(err, kiq.CodeUnavailable) || strings.Contains(err.Error(), "replay") {
			t.Fatalf("unexpected replay error: %v", err)
		}
	}
	if got := logs.String(); strings.Count(got, backend.ErrOperationExpired.Error()) != 2 || !strings.Contains(got, "operation=Enqueue") || !strings.Contains(got, "operation=Fetch") {
		t.Fatalf("missing replay diagnostics: %s", got)
	}
	logs.Reset()
	e.StopFetching()
	w, err := worker.New(worker.Options{Client: c, Queues: []worker.Queue{{Name: "q"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Run(ctx); !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "credentials") {
		t.Fatalf("worker stopped: %v", err)
	}
	if logs.Len() != 0 {
		t.Fatalf("logged fetch interruption: %s", &logs)
	}
}
