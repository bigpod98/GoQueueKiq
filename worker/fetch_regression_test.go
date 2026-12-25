package worker

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
)

type fetchTransportFunc func(*http.Request) (*http.Response, error)

func (f fetchTransportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestEmptyFetchResetsBackoff(t *testing.T) {
	for _, priorFailures := range []int{1, 3} {
		t.Run(fmt.Sprintf("prior_failures_%d", priorFailures), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				statuses := make([]int, priorFailures)
				for i := range statuses {
					statuses[i] = http.StatusServiceUnavailable
				}
				// Recovery may leave the queue empty for several long polls.
				statuses = append(statuses, http.StatusNoContent, http.StatusNoContent, http.StatusServiceUnavailable)
				var calls []time.Time
				c, err := client.New("https://kiqd.example", strings.Repeat("x", 32), client.Options{
					HTTPClient: &http.Client{Transport: fetchTransportFunc(func(r *http.Request) (*http.Response, error) {
						if r.Method != http.MethodPost || r.URL.Path != "/v1/fetch" {
							t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
						}
						index := len(calls)
						calls = append(calls, time.Now())
						status := http.StatusNoContent
						if index < len(statuses) {
							status = statuses[index]
						} else {
							cancel()
						}
						return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
					})},
				})
				if err != nil {
					t.Fatal(err)
				}
				w, err := New(Options{Client: c, Queues: []Queue{{Name: "default"}}})
				if err != nil {
					t.Fatal(err)
				}
				if err := w.Run(ctx); err != nil {
					t.Fatal(err)
				}
				if len(calls) != len(statuses)+1 {
					t.Fatalf("fetch calls: got %d, want %d", len(calls), len(statuses)+1)
				}
				failures := 0
				for i, status := range statuses {
					delay := calls[i+1].Sub(calls[i])
					if status == http.StatusNoContent {
						failures = 0
						if delay != 0 {
							t.Errorf("empty fetch %d delayed next poll by %v", i, delay)
						}
						continue
					}
					failures++
					maximum := time.Second << (failures - 1)
					if delay < maximum/2 || delay > maximum {
						t.Errorf("fetch %d: retry delay %v outside [%v, %v] for failure %d", i, delay, maximum/2, maximum, failures)
					}
				}
			})
		})
	}
}
