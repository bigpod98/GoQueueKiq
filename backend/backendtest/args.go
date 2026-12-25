package backendtest

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Args are opaque JSON, not values to coerce through a backend's decoder.
// Exercise every validating transition as well as exact byte preservation.
func testOpaqueArgs(t *testing.T, b backend.Backend) {
	cases := map[string]string{
		"deep-arrays":       strings.Repeat("[", 1100) + "0" + strings.Repeat("]", 1100),
		"deep-objects":      strings.Repeat(`{"nested":`, 1100) + "null" + strings.Repeat("}", 1100),
		"mixed-nesting":     strings.Repeat(`[{"value":`, 2000) + `"end"` + strings.Repeat("}]", 2000),
		"large-integer":     strings.Repeat("9", 10000),
		"large-exponent":    `1e1000000`,
		"negative-exponent": `-1.25e-1000000`,
		"surrogates":        `["\ud800","\udfff","\ud800\u0041",{"\ud800":"\udc00"}]`,
		"escaped-controls":  ` {"text":"\u0000\u001f\n\r\t\b\f\\\""} `,
	}
	ctx := context.Background()
	for name, source := range cases {
		t.Run(name, func(t *testing.T) {
			args := json.RawMessage(source)
			request := kiq.EnqueueRequest{Queue: "q", Type: "test.job", Args: args}
			if err := request.Validate(1 << 20); err != nil {
				t.Fatalf("fixture not accepted by engine: %v", err)
			}
			job := newJob("q", t0.Add(time.Minute))
			job.Args, job.MaxAttempts, job.MaxDeferrals = args, 25, 100
			stored := enqueue(t, b, job)
			if !bytes.Equal(stored.Args, args) || !bytes.Equal(get(t, b, job.ID).Args, args) {
				t.Fatal("enqueue/get changed opaque args")
			}
			now := t0.Add(time.Minute)
			result, err := b.Tick(ctx, backend.Tick{Now: now})
			if err != nil || result.Promoted != 1 {
				t.Fatalf("promotion: %+v %v", result, err)
			}
			claimed := mustClaim(t, b, now, "q")
			if claimed.ID != job.ID || !bytes.Equal(claimed.Args, args) {
				t.Fatal("claim changed or skipped opaque args")
			}
			now = now.Add(time.Minute)
			result, err = b.Tick(ctx, backend.Tick{Now: now})
			if err != nil || result.Expired != 1 {
				t.Fatalf("expiry: %+v %v", result, err)
			}
			claimed = mustClaim(t, b, now, "q")
			if claimed.ID != job.ID || claimed.Attempt != 2 || !bytes.Equal(claimed.Args, args) {
				t.Fatal("reclaim changed opaque args or attempt")
			}
			if err := b.Complete(ctx, ref(claimed), now); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(get(t, b, job.ID).Args, args) {
				t.Fatal("completion changed opaque args")
			}
		})
	}
}
