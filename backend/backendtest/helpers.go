package backendtest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

var seq int

func newJob(queue string, runAt time.Time) kiq.Job {
	seq++
	state := kiq.StatePending
	if runAt.After(t0) {
		state = kiq.StateScheduled
	}
	return kiq.Job{
		ID:           kiq.NewID(t0.Add(time.Duration(seq) * time.Millisecond)),
		Queue:        queue,
		Type:         "test.job",
		Args:         json.RawMessage(`{"n":1}`),
		State:        state,
		MaxAttempts:  3,
		MaxDeferrals: 2,
		CreatedAt:    t0,
		RunAt:        runAt,
	}
}

func enqueue(t *testing.T, b backend.Backend, job kiq.Job) kiq.Job {
	t.Helper()
	stored, created, err := b.Enqueue(context.Background(), job)
	if err != nil || !created {
		t.Fatalf("Enqueue: created %v, %v", created, err)
	}
	return stored
}

func claim(t *testing.T, b backend.Backend, at time.Time, labels map[string]string, queues ...string) (kiq.Job, bool) {
	t.Helper()
	job, ok, err := b.Claim(context.Background(), backend.Claim{
		Queues: queues, Labels: labels, WorkerID: "w1", Instance: "i1",
		LeaseID: kiq.NewToken(), Now: at, Deadline: at.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return job, ok
}

func mustClaim(t *testing.T, b backend.Backend, at time.Time, queues ...string) kiq.Job {
	t.Helper()
	job, ok := claim(t, b, at, nil, queues...)
	if !ok {
		t.Fatalf("Claim %v: nothing ready", queues)
	}
	return job
}

func ref(job kiq.Job) backend.LeaseRef {
	return backend.LeaseRef{JobID: job.ID, LeaseID: job.LeaseID, WorkerID: job.WorkerID}
}

func get(t *testing.T, b backend.Backend, id string) kiq.Job {
	t.Helper()
	job, err := b.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("Get %s: %v", id, err)
	}
	return job
}

func wantState(t *testing.T, b backend.Backend, id string, state kiq.State) kiq.Job {
	t.Helper()
	job := get(t, b, id)
	if job.State != state {
		t.Fatalf("job %s state %q, want %q", id, job.State, state)
	}
	return job
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error %v, want %v", err, target)
	}
}

func fail(t *testing.T, b backend.Backend, job kiq.Job, at time.Time, retryAt *time.Time) kiq.State {
	t.Helper()
	state, err := b.Fail(context.Background(), ref(job), backend.Failure{
		Error: kiq.JobError{Code: "boom", Message: "failed", Attempt: job.Attempt, At: at}, RetryAt: retryAt, Now: at,
	})
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	return state
}
