package backendtest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Exercise both serial orderings and contested transitions through the same
// assertions, including replay receipts and uniqueness after a replacement.
func testCancelComplete(t *testing.T, b backend.Backend) {
	for _, order := range []string{"complete-first", "cancel-first", "race"} {
		for _, ending := range []string{"fail", "defer", "expiry"} {
			rounds := 1
			if order == "race" {
				rounds = 40
			}
			for i := range rounds {
				t.Run(fmt.Sprintf("%s/%s/%d", order, ending, i), func(t *testing.T) {
					ctx := context.Background()
					baseline := stats(t, b)
					job := newJob("cancel-complete", t0)
					job.UniqueKey = "cancel-complete"
					enqueue(t, b, job)
					active := mustClaim(t, b, t0, job.Queue)
					at := t0.Add(time.Second)
					var cancelled kiq.Job
					var cancelErr error
					var completes [2]error
					cancel := func() { cancelled, cancelErr = b.Cancel(ctx, job.ID, at) }
					switch order {
					case "complete-first":
						completes[0] = b.Complete(ctx, ref(active), at)
						cancel()
						completes[1] = b.Complete(ctx, ref(active), at)
					case "cancel-first":
						cancel()
						for n := range completes {
							completes[n] = b.Complete(ctx, ref(active), at)
						}
					case "race":
						start := make(chan struct{})
						var wg sync.WaitGroup
						wg.Go(func() { <-start; cancel() })
						for n := range completes {
							wg.Go(func() { <-start; completes[n] = b.Complete(ctx, ref(active), at) })
						}
						close(start)
						wg.Wait()
					}
					if cancelErr != nil {
						t.Fatal(cancelErr)
					}
					completed := cancelled.State == kiq.StateCompleted
					if order == "complete-first" && !completed || order == "cancel-first" && completed {
						t.Fatalf("wrong serial ordering: %+v", cancelled)
					}
					for _, err := range completes {
						if completed {
							if err != nil {
								t.Fatalf("winning completion or replay: %v", err)
							}
						} else {
							wantErr(t, err, backend.ErrCancellationRequested)
						}
					}
					if completed {
						got := wantState(t, b, job.ID, kiq.StateCompleted)
						if got.CancelRequested || got.FinishedAt == nil || !got.FinishedAt.Equal(at) {
							t.Fatalf("completed job: %+v", got)
						}
						wantCounters(t, b, baseline.Processed+1, baseline.Failed, baseline.Deferred)
					} else {
						if cancelled.State != kiq.StateActive || !cancelled.CancelRequested {
							t.Fatalf("Cancel: %+v", cancelled)
						}
						// Cancellation is distinguishable only for the live holder.
						// It must never bypass lease identity or deadline fencing.
						wrongLease, wrongHolder := ref(active), ref(active)
						wrongLease.LeaseID = "wrong-lease"
						wrongHolder.WorkerID = "wrong-holder"
						for _, invalid := range []struct {
							lease backend.LeaseRef
							at    time.Time
						}{
							{wrongLease, at}, {wrongHolder, at},
							{ref(active), *active.LeaseDeadline},
						} {
							for _, op := range leaseOps {
								wantErr(t, op.run(b, invalid.lease, invalid.at), backend.ErrLeaseLost)
							}
						}
						// Rejected completion must not write a receipt, counter, or job field.
						if got := get(t, b, job.ID); !reflect.DeepEqual(got, cancelled) {
							t.Fatalf("rejected Complete changed job: %+v", got)
						}
						wantCounters(t, b, baseline.Processed, baseline.Failed, baseline.Deferred)
						if held, err := b.GetByUniqueKey(ctx, job.UniqueKey); err != nil || held.ID != job.ID {
							t.Fatalf("cancel-requested holder: %+v %v", held, err)
						}
						replacement := newJob("replacement", t0.Add(time.Hour))
						replacement.UniqueKey = job.UniqueKey
						if held, created, err := b.Enqueue(ctx, replacement); err != nil || created || held.ID != job.ID {
							t.Fatalf("enqueue during cancellation: %+v %v %v", held, created, err)
						}
						if beat, err := b.Heartbeat(ctx, ref(active), at, *active.LeaseDeadline, nil); err != nil || !beat.Cancel {
							t.Fatalf("heartbeat after rejected completion: %+v %v", beat, err)
						}
						for range 2 {
							switch ending {
							case "fail":
								retryAt := at.Add(time.Minute)
								if state := fail(t, b, active, at, &retryAt); state != kiq.StateCancelled {
									t.Fatalf("Fail: %s", state)
								}
							case "defer":
								if state, err := b.Defer(ctx, ref(active), deferral(active, at, at.Add(time.Minute))); err != nil || state != kiq.StateCancelled {
									t.Fatalf("Defer: %s %v", state, err)
								}
							case "expiry":
								if _, err := b.Tick(ctx, backend.Tick{Now: *active.LeaseDeadline}); err != nil {
									t.Fatal(err)
								}
							}
						}
						got := wantState(t, b, job.ID, kiq.StateCancelled)
						if got.Attempt != active.Attempt || got.LeaseDeadline != nil || got.FinishedAt == nil {
							t.Fatalf("cancelled job: %+v", got)
						}
						deferred := baseline.Deferred
						if ending == "defer" {
							deferred++
						}
						wantCounters(t, b, baseline.Processed+1, baseline.Failed+1, deferred)
					}
					_, err := b.GetByUniqueKey(ctx, job.UniqueKey)
					wantErr(t, err, backend.ErrNotFound)
					replacement := newJob("replacement", t0.Add(time.Hour))
					replacement.UniqueKey = job.UniqueKey
					enqueue(t, b, replacement)
					// Repeated old reports must never release the replacement's unique key.
					for range 2 {
						err := b.Complete(ctx, ref(active), t0.Add(time.Hour))
						if completed {
							if err != nil {
								t.Fatal(err)
							}
						} else if !errors.Is(err, backend.ErrLeaseLost) {
							t.Fatalf("Complete after cancellation: %v", err)
						}
					}
					if !completed {
						switch ending {
						case "fail":
							if state := fail(t, b, active, at, nil); state != kiq.StateCancelled {
								t.Fatalf("replayed Fail: %s", state)
							}
						case "defer":
							if state, err := b.Defer(ctx, ref(active), deferral(active, at, at)); err != nil || state != kiq.StateCancelled {
								t.Fatalf("replayed Defer: %s %v", state, err)
							}
						case "expiry":
							if _, err := b.Tick(ctx, backend.Tick{Now: *active.LeaseDeadline}); err != nil {
								t.Fatal(err)
							}
						}
					}
					if held, err := b.GetByUniqueKey(ctx, job.UniqueKey); err != nil || held.ID != replacement.ID {
						t.Fatalf("replay released replacement: %+v %v", held, err)
					}
					if _, err := b.Cancel(ctx, replacement.ID, at); err != nil {
						t.Fatal(err)
					}
					deferred := baseline.Deferred
					failed := baseline.Failed
					if !completed {
						failed++
						if ending == "defer" {
							deferred++
						}
					}
					wantCounters(t, b, baseline.Processed+1, failed, deferred)
				})
			}
		}
	}
}

func testDeferCancel(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	enqueue(t, b, newJob("q", t0))
	deferred := mustClaim(t, b, t0, "q")
	if _, err := b.Defer(ctx, ref(deferred), deferral(deferred, t0, t0.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	got, err := b.Cancel(ctx, deferred.ID, t0.Add(time.Second))
	if err != nil || got.State != kiq.StateCancelled || got.FinishedAt == nil {
		t.Fatalf("Cancel deferred: %+v %v", got, err)
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(2 * time.Hour)}); err != nil || result.Promoted != 0 {
		t.Fatalf("Tick promoted a cancelled job: %+v %v", result, err)
	}

	enqueue(t, b, newJob("q", t0))
	active := mustClaim(t, b, t0, "q")
	if _, err := b.Cancel(ctx, active.ID, t0); err != nil {
		t.Fatal(err)
	}
	state, err := b.Defer(ctx, ref(active), deferral(active, t0, t0.Add(time.Minute)))
	if err != nil || state != kiq.StateCancelled {
		t.Fatalf("deferring a cancelled job: %v %v", state, err)
	}
	got = wantState(t, b, active.ID, kiq.StateCancelled)
	if got.Attempt != 1 || got.Deferrals != 1 || got.LastDeferral == nil {
		t.Fatalf("cancelled job: %+v", got)
	}

	enqueue(t, b, newJob("q", t0))
	expired := mustClaim(t, b, t0, "q")
	if _, err := b.Tick(ctx, backend.Tick{Now: t0.Add(2 * time.Minute)}); err != nil {
		t.Fatal(err)
	}
	_, err = b.Defer(ctx, ref(expired), deferral(expired, t0, t0.Add(time.Minute)))
	wantErr(t, err, backend.ErrLeaseLost)
}

func testCancel(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	pending := newJob("q", t0)
	pending.UniqueKey = "cancel-key"
	enqueue(t, b, pending)
	scheduled := enqueue(t, b, newJob("q", t0.Add(time.Hour)))
	for _, id := range []string{pending.ID, scheduled.ID} {
		got, err := b.Cancel(ctx, id, t0)
		if err != nil || got.State != kiq.StateCancelled || got.FinishedAt == nil {
			t.Fatalf("Cancel %s: %+v %v", id, got, err)
		}
	}
	if _, err := b.GetByUniqueKey(ctx, "cancel-key"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cancelled job still holds its unique key: %v", err)
	}
	if _, ok := claim(t, b, t0.Add(2*time.Hour), nil, "q"); ok {
		t.Fatal("claimed a cancelled job")
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(2 * time.Hour)}); err != nil || result.Promoted != 0 {
		t.Fatalf("Tick promoted a cancelled job: %+v %v", result, err)
	}

	enqueue(t, b, newJob("q", t0))
	active := mustClaim(t, b, t0, "q")
	got, err := b.Cancel(ctx, active.ID, t0)
	if err != nil || got.State != kiq.StateActive || !got.CancelRequested {
		t.Fatalf("Cancel active: %+v %v", got, err)
	}
	beat, err := b.Heartbeat(ctx, ref(active), t0, t0.Add(time.Minute), nil)
	if err != nil || !beat.Cancel {
		t.Fatalf("Heartbeat after cancel: %+v %v", beat, err)
	}
	retryAt := t0.Add(time.Minute)
	if state := fail(t, b, active, t0, &retryAt); state != kiq.StateCancelled {
		t.Fatalf("failing a cancelled job moved it to %q", state)
	}
	got, err = b.Cancel(ctx, active.ID, t0.Add(time.Hour))
	if err != nil || got.State != kiq.StateCancelled || !got.FinishedAt.Equal(t0) {
		t.Fatalf("Cancel finished job: %+v %v", got, err)
	}
	_, err = b.Cancel(ctx, "missing", t0)
	wantErr(t, err, backend.ErrNotFound)
}
