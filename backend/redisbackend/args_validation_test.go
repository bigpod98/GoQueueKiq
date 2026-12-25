package redisbackend_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestOpaqueArgsAvoidCJSONDecoding(t *testing.T) {
	cases := []struct {
		name, source string
		accepted     bool
	}{
		{"deep-array", strings.Repeat("[", 1100) + "0" + strings.Repeat("]", 1100), true},
		{"deep-object", strings.Repeat(`{"n":`, 1100) + `"end"` + strings.Repeat("}", 1100), true},
		{"huge-exponent", `1e1000000`, true},
		{"huge-integer", strings.Repeat("9", 10000), true},
		{"lone-high-surrogate", `"\ud800"`, true},
		{"lone-low-surrogate", `{"\udfff":"\udfff"}`, true},
		{"surrogate-followed-by-ordinary-escape", `"\ud800\u0041"`, true},
		{"escaped-literal-surrogate-text", `"\\ud800"`, true},
		{"raw-newline", "{\"n\":[\"raw\nnewline\"]}", false},
		{"raw-control-after-escaped-backslash", "\"\\\\\x01\"", false},
		{"invalid-escape", `"\v"`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := context.Background()
			if json.Valid([]byte(tc.source)) != tc.accepted {
				t.Fatal("fixture JSON validity does not match case")
			}
			bad := enqueue(t, b, newJob("q", "", t0.Add(-time.Second)))
			// Inject the exact stored bytes, bypassing Go JSON encoding, to exercise
			// the Lua validation path independently of the opaque Enqueue round trip.
			if err := raw.HSet(ctx, prefix+"job:"+bad.ID, "args", tc.source).Err(); err != nil {
				t.Fatal(err)
			}
			healthy := enqueue(t, b, newJob("q", "", t0))
			got := claim(t, b, "q", t0)
			quarantined := raw.HExists(ctx, prefix+"quarantine", bad.ID).Val()
			if tc.accepted {
				if got.ID != bad.ID || quarantined || !bytes.Equal(got.Args, []byte(tc.source)) {
					t.Fatalf("valid args changed/skipped: id=%s quarantine=%v", got.ID, quarantined)
				}
				stored, err := b.Get(ctx, bad.ID)
				if err != nil || !bytes.Equal(stored.Args, []byte(tc.source)) {
					t.Fatalf("get opaque args: %v", err)
				}
			} else {
				if got.ID != healthy.ID || !quarantined {
					t.Fatalf("damaged strings not quarantined: id=%s quarantine=%v", got.ID, quarantined)
				}
				if state := raw.HGet(ctx, prefix+"job:"+bad.ID, "state").Val(); state != "pending" {
					t.Fatalf("partial mutation: %s", state)
				}
				if attempt := raw.HGet(ctx, prefix+"job:"+bad.ID, "attempt").Val(); attempt != "0" {
					t.Fatalf("partial attempt mutation: %s", attempt)
				}
			}
		})
	}
}
