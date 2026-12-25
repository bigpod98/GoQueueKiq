package main

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestRejectUnsafeStartupConfiguration(t *testing.T) {
	for _, name := range []string{"KIQ_COMPLETED_RETENTION", "KIQ_DEAD_RETENTION", "KIQ_ARGS_LIMIT"} {
		for _, value := range []string{"-1", "-1s", "0", "garbage", ""} {
			t.Run(name+"="+value, func(t *testing.T) {
				t.Setenv(name, value)
				err := run([]string{"--backend", "memory"})
				if err == nil || !strings.Contains(err.Error(), name) {
					t.Fatalf("%v", err)
				}
			})
		}
	}
	for _, name := range []string{"completed-retention", "dead-retention", "args-limit"} {
		for _, value := range []string{"-1", "-1s", "0", "garbage"} {
			err := run([]string{"--" + name, value})
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("%s=%s: %v", name, value, err)
			}
		}
	}
}

type drainingBackend struct {
	backend.Backend
	entered, release, finished, polling chan struct{}
}

func (b *drainingBackend) Complete(ctx context.Context, lease backend.LeaseRef, now time.Time) error {
	close(b.entered)
	defer close(b.finished)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.release:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.Backend.Complete(ctx, lease, now)
}
func (b *drainingBackend) Claim(ctx context.Context, claim backend.Claim) (kiq.Job, bool, error) {
	if claim.Queues[0] == "empty" {
		select {
		case b.polling <- struct{}{}:
		default:
		}
	}
	return b.Backend.Claim(ctx, claim)
}
func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
}
func TestShutdownCompletionDrain(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprint(force), func(t *testing.T) {
			b := &drainingBackend{Backend: memory.New(), entered: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{}), polling: make(chan struct{}, 1)}
			e := server.NewEngine(server.Config{Backend: b})
			token := strings.Repeat("x", 32)
			credentials, err := server.ParseCredentials([]byte(fmt.Sprintf(`{"credentials":[{"id":"admin","tokenSha256":%q,"roles":["admin"]}]}`, server.HashToken(token))))
			if err != nil {
				t.Fatal(err)
			}
			s := httptest.NewServer(server.NewHandler(e, credentials, nil))
			defer s.Close()
			c, err := client.New(s.URL, token, client.Options{AllowHTTP: true})
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			job, err := c.Enqueue(ctx, kiq.EnqueueRequest{Queue: "default", Type: "test"})
			if err != nil {
				t.Fatal(err)
			}
			lease, err := c.Fetch(ctx, kiq.FetchRequest{Queues: []string{"default"}})
			if err != nil || lease == nil {
				t.Fatalf("lease: %v %v", lease, err)
			}
			complete := make(chan error, 1)
			go func() { complete <- c.Complete(ctx, job.Job.ID, lease.LeaseID) }()
			await(t, b.entered)
			polled := make(chan error, 1)
			go func() {
				_, err := c.Fetch(ctx, kiq.FetchRequest{Queues: []string{"empty"}, WaitSeconds: 60})
				polled <- err
			}()
			await(t, b.polling)
			shutdown := make(chan error, 1)
			drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if force {
				cancel()
			}
			go func() { shutdown <- shutdownHTTP(drainCtx, s.Config, e) }()
			select {
			case err := <-polled:
				if err == nil {
					t.Fatal("interrupted poll succeeded")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("poll did not stop")
			}
			if !force {
				close(b.release)
			}
			select {
			case err := <-complete:
				if (err == nil) == force {
					t.Fatalf("force %v complete %v", force, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("completion did not return")
			}
			await(t, b.finished)
			select {
			case err := <-shutdown:
				if (err == nil) == force {
					t.Fatalf("force %v shutdown %v", force, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown did not return")
			}
			stored, err := b.Get(ctx, job.Job.ID)
			if err != nil {
				t.Fatal(err)
			}
			want := kiq.StateCompleted
			if force {
				want = kiq.StateActive
			}
			if stored.State != want {
				t.Fatalf("state %s want %s", stored.State, want)
			}
		})
	}
}
