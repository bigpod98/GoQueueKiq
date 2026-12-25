package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestProtocolFetchErrorsDrainAndReturn(t *testing.T) {
	for _, body := range []string{"{", strings.Repeat("x", 1025)} {
		name := "malformed"
		if len(body) > 1024 {
			name = "oversized"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var fetches atomic.Int32
			started := make(chan struct{})
			cleaned := make(chan struct{})
			// Use the real server for the first claim and every lease operation;
			// corrupt only the next fetch response while a handler is running.
			var handler http.Handler
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				handler = next
				return next
			})
			response, err := c.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "default", Type: "test", MaxAttempts: 1})
			if err != nil {
				t.Fatal(err)
			}
			httpServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/fetch" && fetches.Add(1) > 1 {
					select {
					case <-started:
					case <-r.Context().Done():
						return
					}
					_, _ = rw.Write([]byte(body))
					return
				}
				handler.ServeHTTP(rw, r)
			}))
			defer httpServer.Close()
			w.options.Client, err = client.New(httpServer.URL, strings.Repeat("w", 32), client.Options{AllowHTTP: true, MaxResponseBytes: 1024})
			if err != nil {
				t.Fatal(err)
			}
			w.options.Concurrency = 2
			w.Handle("test", func(ctx context.Context, j *Job) error {
				close(started)
				<-ctx.Done()
				close(cleaned)
				return nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err = w.Run(ctx)
			if err == nil || fetches.Load() != 2 || ctx.Err() != nil {
				t.Fatalf("worker did not stop on protocol failure: %v fetches=%d context=%v", err, fetches.Load(), ctx.Err())
			}
			if name == "oversized" && !errors.Is(err, client.ErrResponseTooLarge) {
				t.Fatalf("lost response limit error: %v", err)
			}
			var syntax *json.SyntaxError
			if name == "malformed" && !errors.As(err, &syntax) {
				t.Fatalf("lost decode error: %v", err)
			}
			select {
			case <-cleaned:
			default:
				t.Fatal("Run returned before handler cleanup")
			}
			job, err := c.Get(context.Background(), response.Job.ID)
			if err != nil || job.State != kiq.StateDead || job.LastError == nil || job.LastError.Code != "worker_stopped" {
				t.Fatalf("drain: %+v %v", job, err)
			}
		})
	}
}
