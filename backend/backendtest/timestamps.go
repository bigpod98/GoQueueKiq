package backendtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Exercise both score extremes, negative magnitude ordering, the epoch, and
// equal times within and across requirement sets. Reverse insertion order
// ensures the ID tie-break is independent of insertion or requirement hash.
func testTimestampOrder(t *testing.T, b backend.Backend) {
	const maxMS int64 = 1<<53 - 1
	times := []int64{-maxMS, -maxMS + 1, time.Time{}.UnixMilli(), -100, -2, -1, 0, 1, 100, maxMS - 1, maxMS}
	var want []string
	for i := len(times) - 1; i >= 0; i-- {
		at := time.UnixMilli(times[i]).UTC()
		for j := 3; j >= 0; j-- {
			job := newJob("timestamps", at)
			job.ID = fmt.Sprintf("timestamp-%02d-%d", i, j)
			job.State = kiq.StatePending // The engine supplies state, independently of its clock.
			job.CreatedAt = at
			if j%2 == 1 {
				job.Requires = map[string]string{"os": "linux"}
			}
			stored := enqueue(t, b, job)
			got := get(t, b, job.ID)
			if !stored.RunAt.Equal(at) || !got.RunAt.Equal(at) || !got.CreatedAt.Equal(at) {
				t.Fatalf("timestamp %d did not round trip: stored %+v, got %+v", times[i], stored, got)
			}
		}
	}
	for i := range times {
		for j := range 4 {
			want = append(want, fmt.Sprintf("timestamp-%02d-%d", i, j))
		}
	}
	wantIDs(t, "timestamp list", listAll(t, b, kiq.StatePending, "timestamps", 3), want)
	for _, id := range want {
		got, ok := claim(t, b, t0, map[string]string{"os": "linux"}, "timestamps")
		if !ok || got.ID != id || got.Attempt != 1 {
			t.Fatalf("timestamp claim: got %+v %v, want %s on attempt 1", got, ok, id)
		}
	}
	if _, ok := claim(t, b, t0, nil, "timestamps"); ok {
		t.Fatal("claimed a timestamp job twice")
	}
}

// Promote, retry, defer, and expire leases before the Unix epoch, including
// exact due/deadline equality, so all ways of creating pending heads agree.
func testNegativeTimestampTransitions(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	at := time.UnixMilli(-600000).UTC()
	runAt := at.Add(time.Second)
	job := newJob("negative", runAt)
	job.State = kiq.StateScheduled
	enqueue(t, b, job)
	if result, err := b.Tick(ctx, backend.Tick{Now: at}); err != nil || result.Promoted != 0 {
		t.Fatalf("early Tick: %+v %v", result, err)
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: runAt}); err != nil || result.Promoted != 1 {
		t.Fatalf("due Tick: %+v %v", result, err)
	}
	first := mustClaim(t, b, runAt, "negative")
	retryAt := runAt.Add(time.Second)
	if state := fail(t, b, first, runAt, &retryAt); state != kiq.StateRetrying {
		t.Fatalf("Fail: %s", state)
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: retryAt}); err != nil || result.Promoted != 1 {
		t.Fatalf("retry Tick: %+v %v", result, err)
	}
	second := mustClaim(t, b, retryAt, "negative")
	deferAt := retryAt.Add(time.Second)
	if state, err := b.Defer(ctx, ref(second), deferral(second, retryAt, deferAt)); err != nil || state != kiq.StateDeferred {
		t.Fatalf("Defer: %s %v", state, err)
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: deferAt}); err != nil || result.Promoted != 1 {
		t.Fatalf("defer Tick: %+v %v", result, err)
	}
	third := mustClaim(t, b, deferAt, "negative")
	deadline := *third.LeaseDeadline
	wantErr(t, b.Complete(ctx, ref(third), deadline), backend.ErrLeaseLost)
	if result, err := b.Tick(ctx, backend.Tick{Now: deadline}); err != nil || result.Expired != 1 {
		t.Fatalf("expiry Tick: %+v %v", result, err)
	}
	last := mustClaim(t, b, deadline, "negative")
	if last.ID != job.ID || last.Attempt != 3 {
		t.Fatalf("claim after expiry: %+v", last)
	}
	if err := b.Complete(ctx, ref(last), deadline); err != nil {
		t.Fatal(err)
	}
	wantCounters(t, b, 3, 2, 1)
}
