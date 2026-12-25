package backendtest

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Every lease method distinguishes absent jobs from existing jobs whose lease
// cannot authorize the operation. Removing a job also removes replay receipts.
func testLeaseJobExistence(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	operations := map[string]func(backend.LeaseRef, time.Time) error{
		"heartbeat": func(lease backend.LeaseRef, now time.Time) error {
			_, err := b.Heartbeat(ctx, lease, now, now.Add(time.Minute), nil)
			return err
		},
		"complete": func(lease backend.LeaseRef, now time.Time) error {
			return b.Complete(ctx, lease, now)
		},
		"fail": func(lease backend.LeaseRef, now time.Time) error {
			_, err := b.Fail(ctx, lease, backend.Failure{Now: now, Error: kiq.JobError{Code: "error", At: now}})
			return err
		},
		"defer": func(lease backend.LeaseRef, now time.Time) error {
			_, err := b.Defer(ctx, lease, backend.Deferral{Now: now, RunAt: now.Add(time.Minute), Reason: kiq.Deferral{Code: "busy", At: now}})
			return err
		},
	}
	for name, operation := range operations {
		t.Run(name, func(t *testing.T) {
			wantErr(t, operation(backend.LeaseRef{JobID: "missing", LeaseID: "wrong", WorkerID: "wrong"}, t0), backend.ErrNotFound)
			job := enqueue(t, b, newJob(name, t0))
			wantErr(t, operation(ref(job), t0), backend.ErrLeaseLost)
			job = mustClaim(t, b, t0, name)
			before, err := b.Stats(ctx)
			if err != nil {
				t.Fatal(err)
			}
			wrongLease, wrongHolder := ref(job), ref(job)
			wrongLease.LeaseID = "wrong"
			wrongHolder.WorkerID = "wrong"
			wantErr(t, operation(wrongLease, t0), backend.ErrLeaseLost)
			wantErr(t, operation(wrongHolder, t0), backend.ErrLeaseLost)
			wantErr(t, operation(ref(job), *job.LeaseDeadline), backend.ErrLeaseLost)
			if got := get(t, b, job.ID); !reflect.DeepEqual(got, job) {
				t.Fatalf("rejected operations changed job: %+v, want %+v", got, job)
			}
			if after, err := b.Stats(ctx); err != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("rejected operations changed stats: %+v %v, want %+v", after, err, before)
			}
			// Check both explicit deletion and maintenance pruning, including
			// complete's previously accepted, replayable report.
			for _, remove := range []string{"delete", "prune"} {
				if remove == "prune" {
					enqueue(t, b, newJob(name, t0))
					job = mustClaim(t, b, t0, name)
				}
				if err := b.Complete(ctx, ref(job), t0); err != nil {
					t.Fatal(err)
				}
				if remove == "delete" {
					if err := b.Delete(ctx, job.ID); err != nil {
						t.Fatal(err)
					}
				} else if result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Second), CompletedBefore: t0.Add(time.Millisecond)}); err != nil || result.Pruned != 1 {
					t.Fatalf("prune: %+v %v", result, err)
				}
				wantErr(t, operation(ref(job), t0.Add(time.Second)), backend.ErrNotFound)
			}
		})
	}
}

func testQueueNamesRetained(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	pause(t, b, "prepaused", t0)
	pause(t, b, "resumed", t0)
	resume(t, b, "resumed", t0)
	resume(t, b, "unknown", t0)
	for _, queue := range []string{"deleted", "pruned"} {
		job := enqueue(t, b, newJob(queue, t0))
		if _, err := b.Cancel(ctx, job.ID, t0); err != nil {
			t.Fatal(err)
		}
		if queue == "deleted" {
			if err := b.Delete(ctx, job.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	later := t0.Add(24 * time.Hour)
	if result, err := b.Tick(ctx, backend.Tick{Now: later, CompletedBefore: later}); err != nil || result.Pruned != 1 {
		t.Fatalf("prune: %+v %v", result, err)
	}
	listed := queues(t, b, later)
	if len(listed) != 4 {
		t.Fatalf("known queues: %+v, want prepaused, resumed, deleted, pruned", listed)
	}
	for _, name := range []string{"resumed", "deleted", "pruned"} {
		wantQueue(t, "retained name", listed[name], name, 0, 0, nil)
	}
	wantQueue(t, "retained pre-pause", listed["prepaused"], "prepaused", 0, 0, &t0)
	first := newJob("prepaused", later)
	first.State = kiq.StatePending // the first job arrives after maintenance
	job := enqueue(t, b, first)
	if got, ok := claim(t, b, later, nil, "prepaused"); ok {
		t.Fatalf("maintenance erased pre-pause; claimed %s", got.ID)
	}
	resume(t, b, "prepaused", later)
	if got := mustClaim(t, b, later, "prepaused"); got.ID != job.ID {
		t.Fatalf("claim after resume: %s, want %s", got.ID, job.ID)
	}
}
