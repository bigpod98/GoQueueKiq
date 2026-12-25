package kiq

import (
	"testing"
	"time"
)

func TestBackoffBounds(t *testing.T) {
	for _, attempt := range []int{309, 310, 1000, int(^uint(0) >> 1)} {
		for range 100 {
			delay := Backoff(attempt)
			if delay <= 0 || delay > MaxBackoff {
				t.Fatalf("attempt %d: %v", attempt, delay)
			}
		}
	}
	for attempt := 1; attempt <= DefaultMaxAttempts; attempt++ {
		base := time.Duration(attempt*attempt*attempt*attempt+15) * time.Second
		for range 100 {
			delay := Backoff(attempt)
			if delay < base || delay > base+time.Duration(9*attempt)*time.Second {
				t.Fatalf("attempt %d: %v", attempt, delay)
			}
		}
	}
}
