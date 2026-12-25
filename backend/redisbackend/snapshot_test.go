package redisbackend_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/redis/go-redis/v9"
)

// stepProxy forwards single commands to Redis in lockstep and calls step
// after each reply, so another client's transition lands between any two
// commands of one backend call, even when they were sent as one pipeline.
func stepProxy(t *testing.T, upstream string, step func()) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var conns sync.Map
	t.Cleanup(func() {
		_ = listener.Close()
		conns.Range(func(key, _ any) bool { _ = key.(net.Conn).Close(); return true })
		wg.Wait()
	})
	wg.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			conns.Store(client, true)
			wg.Go(func() {
				defer client.Close()
				server, err := net.Dial("tcp", upstream)
				if err != nil {
					return
				}
				defer server.Close()
				in, out := bufio.NewReader(client), bufio.NewReader(server)
				for {
					request, err := respFrame(in)
					if err != nil {
						return
					}
					if _, err := server.Write(request); err != nil {
						return
					}
					reply, err := respFrame(out)
					if err != nil {
						return
					}
					step()
					if _, err := client.Write(reply); err != nil {
						return
					}
				}
			})
		}
	})
	return listener.Addr().String()
}

// TestSummariesAreSnapshots runs a transition after every command a summary
// sends and checks that the summary equals the storage at one instant.
func TestSummariesAreSnapshots(t *testing.T) {
	type summary struct {
		queues []kiq.QueueStats
		stats  kiq.Stats
	}
	for _, method := range []string{"Queues", "Stats"} {
		t.Run(method, func(t *testing.T) {
			ctx := context.Background()
			direct, raw, prefix := open(t)
			t.Cleanup(func() { _ = direct.Close() })
			options, err := redis.ParseURL(os.Getenv("KIQ_TEST_REDIS_URL"))
			if err != nil {
				t.Fatal(err)
			}

			// Each step is one transition: a new oldest job, a pause that adds
			// a queue name, a claim that also quarantines a damaged job, and
			// its completion. The queues rotate on a different period, so
			// steps drift against the order of reads.
			// The proxy runs on a separate goroutine. Synchronize its
			// transitions with the test independently of socket delivery.
			var mu sync.Mutex
			var history []summary
			var armed bool
			var steps int
			var lease kiq.Job
			record := func() {
				var now summary
				var err error
				if now.queues, err = direct.Queues(ctx, t0); err != nil {
					t.Error(err)
				}
				if now.stats, err = direct.Stats(ctx); err != nil {
					t.Error(err)
				}
				history = append(history, now)
			}
			transition := func() {
				queue := fmt.Sprintf("q%d", steps%3)
				var err error
				switch steps % 4 {
				case 0:
					_, _, err = direct.Enqueue(ctx, newJob(queue, "", t0.Add(-time.Duration(steps+1)*time.Second)))
				case 1:
					_, err = direct.PauseQueue(ctx, fmt.Sprintf("p%03d", steps), t0.Add(time.Duration(steps)*time.Second))
				case 2:
					bad := newJob("damaged", "", t0)
					if _, _, err := direct.Enqueue(ctx, bad); err != nil {
						t.Errorf("step %d: %v", steps, err)
					}
					if err := raw.HDel(ctx, prefix+"job:"+bad.ID, "maxAttempts").Err(); err != nil {
						t.Errorf("step %d: %v", steps, err)
					}
					var ok bool
					lease, ok, err = direct.Claim(ctx, backend.Claim{Queues: []string{"damaged", queue}, WorkerID: "w",
						LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)})
					if !ok {
						t.Errorf("step %d claimed nothing", steps)
					}
				case 3:
					err = direct.Complete(ctx, ref(lease), t0)
				}
				if err != nil {
					t.Errorf("step %d: %v", steps, err)
				}
				steps++
			}
			for range 2 {
				for _, queue := range []string{"q0", "q1", "q2"} {
					enqueue(t, direct, newJob(queue, "", t0))
				}
			}
			options.Addr = stepProxy(t, options.Addr, func() {
				mu.Lock()
				defer mu.Unlock()
				if armed {
					transition()
					record()
				}
			})
			options.Protocol = 2
			options.DisableIdentity = true
			options.PoolSize = 1
			through := redisbackend.New(redis.NewClient(options), redisbackend.Options{Prefix: prefix})
			t.Cleanup(func() { _ = through.Close() })
			read := func() (got summary, err error) {
				if method == "Queues" {
					got.queues, err = through.Queues(ctx, t0)
				} else {
					got.stats, err = through.Stats(ctx)
				}
				return got, err
			}
			// Connect, check the layout, and load the script undisturbed.
			if _, err := read(); err != nil {
				t.Fatal(err)
			}
			for range 12 {
				mu.Lock()
				history = nil
				record()
				armed = true
				mu.Unlock()
				got, err := read()
				mu.Lock()
				armed = false
				mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
				matched := false
				for _, want := range history {
					if method == "Queues" {
						matched = matched || reflect.DeepEqual(got.queues, want.queues)
					} else {
						matched = matched || reflect.DeepEqual(got.stats, want.stats)
					}
				}
				if !matched {
					t.Fatalf("%s returned a mix of %d instants: %+v", method, len(history), got)
				}
			}
			if steps < 12 {
				t.Fatalf("only %d transitions ran during 12 reads", steps)
			}
		})
	}
}
