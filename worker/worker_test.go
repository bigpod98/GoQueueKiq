package worker

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestNewQueueWeights(t *testing.T) {
	c, err := client.New("https://kiqd.example", strings.Repeat("x", 32), client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	maxInt := int(^uint(0) >> 1)
	for _, tc := range []struct {
		name    string
		weights []int
		invalid bool
	}{
		{"strict", []int{0, 0, 0}, false},
		{"single maximum", []int{maxInt}, false},
		{"total maximum", []int{maxInt - 1, 1}, false},
		{"zero at maximum", []int{0, maxInt - 1}, false},
		{"overflow by one", []int{maxInt, 1}, true},
		{"zero causes overflow", []int{maxInt, 0}, true},
		{"zero before maximum", []int{0, maxInt}, true},
		{"negative wrapped sum", []int{maxInt, maxInt}, true},
		{"positive wrapped sum", []int{maxInt, maxInt, 3}, true},
		{"negative weight", []int{-1}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queues := make([]Queue, len(tc.weights))
			for i, weight := range tc.weights {
				queues[i] = Queue{Name: string(rune('a' + i)), Weight: weight}
			}
			w, err := New(Options{Client: c, Queues: queues})
			if tc.invalid {
				if err == nil || w != nil {
					t.Fatalf("New returned (%v, %v) for invalid weights %v", w, err, tc.weights)
				}
				if tc.weights[0] >= 0 && !strings.Contains(err.Error(), "total effective queue weight") {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := make([]string, len(queues))
			for i, queue := range queues {
				want[i] = queue.Name
			}
			for range 100 {
				got := w.order() // Accepted boundary weights must never panic.
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Fatalf("order returned %v, want queues %v", got, want)
				}
			}
		})
	}
}

func TestNewCopiesQueues(t *testing.T) {
	c, err := client.New("https://kiqd.example", strings.Repeat("x", 32), client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	queues := []Queue{{Name: "a", Weight: 1}, {Name: "b", Weight: 1}}
	w, err := New(Options{Client: c, Queues: queues})
	if err != nil {
		t.Fatal(err)
	}
	queues[0] = Queue{Name: "changed", Weight: int(^uint(0) >> 1)}
	got := w.order()
	slices.Sort(got)
	if !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("caller mutation changed validated queues: %v", got)
	}
}

func TestOrder(t *testing.T) {
	strict := &Worker{options: Options{Queues: []Queue{{Name: "a"}, {Name: "b"}, {Name: "c"}}}}
	for range 10 {
		if got := strict.order(); got[0] != "a" || got[1] != "b" || got[2] != "c" {
			t.Fatalf("strict order %v", got)
		}
	}
	weighted := &Worker{options: Options{Queues: []Queue{{Name: "heavy", Weight: 9}, {Name: "light", Weight: 1}}}}
	first := map[string]int{}
	for range 2000 {
		got := weighted.order()
		if len(got) != 2 || got[0] == got[1] {
			t.Fatalf("weighted order %v", got)
		}
		first[got[0]]++
	}
	if first["heavy"] < 1600 || first["light"] < 100 {
		t.Fatalf("weighted first picks %v", first)
	}
	mixed := &Worker{options: Options{Queues: []Queue{{Name: "zero"}, {Name: "one", Weight: 1}}}}
	first = map[string]int{}
	for range 2000 {
		got := mixed.order()
		if len(got) != 2 || got[0] == got[1] {
			t.Fatalf("mixed zero and positive weight order %v", got)
		}
		first[got[0]]++
	}
	if first["zero"] < 700 || first["one"] < 700 {
		t.Fatalf("zero weight should act as weight 1 in weighted mode: %v", first)
	}
}

func TestFailure(t *testing.T) {
	plain := failure(context.Background(), errors.New("boom"))
	if plain.Code != "error" || !plain.Retryable || plain.Message != "boom" {
		t.Fatalf("plain error: %+v", plain)
	}
	permanent := failure(context.Background(), Permanent("bad_input", errors.New("no streams")))
	if permanent.Code != "bad_input" || permanent.Retryable || permanent.RetryInSeconds != nil {
		t.Fatalf("permanent: %+v", permanent)
	}
	later := failure(context.Background(), RetryAfter("busy", 90*time.Second, errors.New("rate limited")))
	if !later.Retryable || later.RetryInSeconds == nil || *later.RetryInSeconds != 90 {
		t.Fatalf("retry after: %+v", later)
	}
	invalidCode := failure(context.Background(), Permanent("Not Valid", errors.New("x")))
	if invalidCode.Code != "error" {
		t.Fatalf("invalid code passed through: %+v", invalidCode)
	}
	for cause, code := range map[error]string{ErrCancelled: kiq.FailureCancelled, ErrShutdown: "worker_stopped", ErrTimeout: "timeout"} {
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(cause)
		if got := failure(ctx, ctx.Err()); got.Code != code {
			t.Fatalf("cause %v reported %+v", cause, got)
		}
	}
	deferred, ok := deferral(Defer("attempt_active", 90*time.Second, errors.New("still running")))
	if !ok || deferred.Code != "attempt_active" || deferred.Message != "still running" || deferred.DeferInSeconds != 90 {
		t.Fatalf("deferral: %+v %v", deferred, ok)
	}
	if deferred, ok := deferral(Defer("api_unavailable", 0, errors.New("x"))); !ok || deferred.DeferInSeconds != 0 {
		t.Fatalf("deferral without delay: %+v %v", deferred, ok)
	}
	for _, err := range []error{Retry("x", errors.New("x")), errors.New("plain")} {
		if _, ok := deferral(err); ok {
			t.Fatalf("%v treated as a deferral", err)
		}
	}
	if got, ok := deferral(Defer("Not Valid", time.Second, nil)); !ok || got.Code != "error" || got.DeferInSeconds != 1 {
		t.Fatalf("invalid deferral code lost intent: %+v %v", got, ok)
	}
	long := make([]rune, 1500)
	for i := range long {
		long[i] = 'é'
	}
	if got := []rune(failure(context.Background(), errors.New(string(long))).Message); len(got) != 1000 {
		t.Fatalf("message of %d characters", len(got))
	}
}

func TestNilErrorsAndInvalidCodes(t *testing.T) {
	for _, code := range []string{"valid", "Not Valid"} {
		for _, tc := range []struct {
			name  string
			err   error
			retry bool
			delay int
		}{
			{"permanent", Permanent(code, nil), false, 0},
			{"retry", Retry(code, nil), true, 0},
			{"retryAfter", RetryAfter(code, 17*time.Second, nil), true, 17},
		} {
			t.Run(code+"/"+tc.name, func(t *testing.T) {
				_ = tc.err.Error() // logging must also be safe
				r := failure(context.Background(), tc.err)
				if r.Code != errorCode(code) || r.Retryable != tc.retry || r.Message != "" {
					t.Fatalf("report: %+v", r)
				}
				if tc.delay > 0 && (r.RetryInSeconds == nil || *r.RetryInSeconds != tc.delay) {
					t.Fatalf("lost retry delay: %+v", r)
				}
			})
		}
		deferred := Defer(code, 17*time.Second, nil)
		_ = deferred.Error()
		if r, ok := deferral(deferred); !ok || r.Code != errorCode(code) || r.Message != "" || r.DeferInSeconds != 17 {
			t.Fatalf("deferral: %+v %v", r, ok)
		}
	}
	var typedNil *Error
	_ = typedNil.Error()
	_ = typedNil.Unwrap()
	_ = failure(context.Background(), typedNil)
	_ = failure(context.Background(), nil)
	if _, ok := deferral(typedNil); ok {
		t.Fatal("typed nil treated as deferral")
	}
}

func TestRetryAndDeferDelays(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
		want  int
	}{
		{"negative", -time.Second, 0},
		{"zero", 0, 0},
		{"nanosecond", time.Nanosecond, 1},
		{"subsecond", 200 * time.Millisecond, 1},
		{"belowHalfSecond", 499 * time.Millisecond, 1},
		{"halfSecond", 500 * time.Millisecond, 1},
		{"second", time.Second, 1},
		{"roundDown", 1400 * time.Millisecond, 1},
		{"roundUp", 1500 * time.Millisecond, 2},
		{"limit", kiq.MaxTimeoutSeconds * time.Second, kiq.MaxTimeoutSeconds},
		{"aboveLimit", time.Duration(1<<63 - 1), kiq.MaxTimeoutSeconds},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retry := failure(context.Background(), RetryAfter("busy", tc.delay, nil))
			if !retry.Retryable {
				t.Fatal("retry is not retryable")
			}
			if tc.delay <= 0 {
				if retry.RetryInSeconds != nil {
					t.Fatalf("server backoff replaced with %d", *retry.RetryInSeconds)
				}
			} else if retry.RetryInSeconds == nil || *retry.RetryInSeconds != tc.want {
				t.Fatalf("retry delay: %+v, want %d seconds", retry, tc.want)
			}
			deferRequest, ok := deferral(Defer("busy", tc.delay, nil))
			if !ok || deferRequest.DeferInSeconds != tc.want {
				t.Fatalf("defer delay: %+v %v, want %d seconds", deferRequest, ok, tc.want)
			}
		})
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(ErrShutdown)
	retry := failure(ctx, nil)
	if !retry.Retryable || retry.RetryInSeconds == nil || *retry.RetryInSeconds != 0 {
		t.Fatalf("shutdown must retain explicit immediate retry: %+v", retry)
	}
}

func TestHandlerTextUsesValidUTF8(t *testing.T) {
	// Invalid bytes in handler output are replaced individually by the HTTP
	// encoder. Embedded reports must also pass the engine's UTF-8 validation.
	const raw = "bad\xff\xfe"
	const want = "bad\ufffd\ufffd"
	if got := failure(t.Context(), errors.New(raw)).Message; got != want {
		t.Fatalf("failure message = %q", got)
	}
	job := &Job{}
	job.Progress(0.5, raw)
	if got := job.heartbeatRequest(15).Message; got != want {
		t.Fatalf("progress message = %q", got)
	}
}
