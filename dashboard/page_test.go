package dashboard

import (
	"testing"
	"time"
)

func TestFormatting(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, test := range []struct{ got, want string }{
		{number(int64(0)), "0"}, {number(999), "999"}, {number(1000), "1,000"}, {number(1234567), "1,234,567"},
		{span(0), "0.0s"}, {span(2.34), "2.3s"}, {span(59.9), "59s"}, {span(3725), "1h 2m"}, {span(3605), "1h"},
		{units(86400), "1d"}, {units(90061), "1d 1h"}, {units(0), "0s"},
		{distance(now, now), "now"}, {distance(now, now.Add(time.Minute)), "in 1m"}, {distance(now, now.Add(-36*time.Hour)), "1d 12h ago"},
		// Beyond the range of time.Duration.
		{distance(now, now.AddDate(7000, 0, 0))[:7], "in 7004"},
	} {
		if test.got != test.want {
			t.Errorf("got %q, want %q", test.got, test.want)
		}
	}
	if got := percent(0.29); got != 29 {
		t.Errorf("percent(0.29) = %d", got)
	}
	if got := percent(0.999); got != 99 {
		t.Errorf("percent(0.999) = %d", got)
	}
}

func TestNesting(t *testing.T) {
	for args, want := range map[string]int{`1`: 0, `[]`: 1, `{"a":[{}],"b":[]}`: 3, `["[[[",{}]`: 2, `["\"[[",[]]`: 2, `"\`: 0} {
		if got := nesting([]byte(args)); got != want {
			t.Errorf("nesting(%s) = %d, want %d", args, got, want)
		}
	}
}
