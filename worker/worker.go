// Package worker runs job handlers over HTTP or in process. A Worker long-polls for
// jobs with bounded concurrency, heartbeats every lease while its handler
// runs, cancels the handler's context when the job is cancelled, its lease
// is lost, it times out, or the worker shuts down, and reports the outcome.
//
// Delivery is at least once: a handler can run again after a crash, lost
// lease, or lost acknowledgement, so handlers must be idempotent.
package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	mathrand "math/rand/v2"
	"os"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/internal/clientutil"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// HandlerFunc performs a job. Returning nil completes it unless its context
// was cancelled; context causes take precedence over every return value.
// Handlers must observe cancellation and finish cleanup before returning.
// Cancellation is cooperative: Go handlers cannot be forcibly terminated.
// Leases continue renewing during cleanup. See Error for controlling retries.
type HandlerFunc func(ctx context.Context, job *Job) error

// Middleware wraps every handler, for example for logging or metrics.
type Middleware func(next HandlerFunc) HandlerFunc

// Queue is a queue to fetch from. If all weights are zero, queues are tried
// in order (strict priority). If any weight is positive, each fetch orders
// queues randomly in proportion to weight, treating zero as weight 1.
// Weights must be nonnegative and their effective sum must fit in an int.
type Queue struct {
	Name   string
	Weight int
}

// Client is the lease API used by a Worker. Both *client.Client (HTTP) and
// *server.LocalClient (embedded) implement it. Implementations must support
// concurrent calls, set Lease.LocalDeadline from the fetch start time, and
// preserve client.IsLeaseLost, client.IsCode and client.Temporary semantics.
type Client interface {
	Fetch(context.Context, kiq.FetchRequest) (*kiq.Lease, error)
	Heartbeat(context.Context, string, string, kiq.HeartbeatRequest) (kiq.HeartbeatResponse, error)
	Complete(context.Context, string, string) error
	Fail(context.Context, string, string, kiq.FailRequest) (kiq.State, error)
	Defer(context.Context, string, string, kiq.DeferRequest) (kiq.State, error)
}

// Options configures a Worker.
type Options struct {
	Client Client
	Queues []Queue
	// Labels describe the worker's capabilities; jobs whose requirements
	// they do not satisfy are left for other workers.
	Labels map[string]string
	// Concurrency is the number of jobs run at once; zero uses 1.
	Concurrency int
	// Instance distinguishes processes sharing a credential; empty uses the
	// host name and process ID.
	Instance string
	// LeaseSeconds is the lease length; zero uses kiq.DefaultLeaseSeconds.
	LeaseSeconds int
	// WaitSeconds is each fetch's long poll; zero uses half the lease,
	// capped at 30 seconds. Explicit values must be shorter than the lease.
	WaitSeconds int
	// ShutdownTimeout is how long running jobs may finish after Run's
	// context ends before their contexts are cancelled; zero uses 30
	// seconds.
	ShutdownTimeout time.Duration
	Log             *slog.Logger
}

// Worker fetches and runs jobs.
type Worker struct {
	options    Options
	log        *slog.Logger
	handlers   map[string]HandlerFunc
	middleware []Middleware
}

// New creates a worker. Register handlers before calling Run.
func New(options Options) (*Worker, error) {
	// An interface containing a nil *client.Client must still be rejected.
	if clientutil.IsNil(options.Client) {
		return nil, errors.New("worker: a client is required")
	}
	if len(options.Queues) == 0 || len(options.Queues) > kiq.MaxFetchQueues {
		return nil, fmt.Errorf("worker: list 1-%d queues", kiq.MaxFetchQueues)
	}
	options.Queues = slices.Clone(options.Queues)
	totalWeight := 0
	maxWeight := int(^uint(0) >> 1)
	for _, queue := range options.Queues {
		if !kiq.ValidName(queue.Name) || queue.Weight < 0 {
			return nil, fmt.Errorf("worker: invalid queue %q", queue.Name)
		}
		weight := max(1, queue.Weight)
		if weight > maxWeight-totalWeight {
			return nil, fmt.Errorf("worker: total effective queue weight exceeds maximum int (%d)", maxWeight)
		}
		totalWeight += weight
	}
	if err := kiq.ValidateLabels(options.Labels); err != nil {
		return nil, fmt.Errorf("worker: %w", err)
	}
	options.Instance = cmp.Or(options.Instance, defaultInstance())
	if !kiq.ValidName(options.Instance) {
		return nil, fmt.Errorf("worker: invalid instance %q", options.Instance)
	}
	options.Concurrency = max(1, options.Concurrency)
	options.LeaseSeconds = cmp.Or(options.LeaseSeconds, kiq.DefaultLeaseSeconds)
	if options.LeaseSeconds < kiq.MinLeaseSeconds || options.LeaseSeconds > kiq.MaxLeaseSeconds {
		return nil, fmt.Errorf("worker: leaseSeconds must be between %d and %d", kiq.MinLeaseSeconds, kiq.MaxLeaseSeconds)
	}
	options.WaitSeconds = cmp.Or(options.WaitSeconds, min(30, options.LeaseSeconds/2))
	if options.WaitSeconds < 0 || options.WaitSeconds > kiq.MaxWaitSeconds {
		return nil, fmt.Errorf("worker: waitSeconds must be between 0 and %d", kiq.MaxWaitSeconds)
	}
	if options.WaitSeconds >= options.LeaseSeconds {
		return nil, errors.New("worker: waitSeconds must be shorter than leaseSeconds")
	}
	options.ShutdownTimeout = cmp.Or(options.ShutdownTimeout, 30*time.Second)
	log := options.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Worker{options: options, log: log, handlers: map[string]HandlerFunc{}}, nil
}

var invalidInstance = regexp.MustCompile(`[^A-Za-z0-9._:-]+`)

func defaultInstance() string {
	host, _ := os.Hostname()
	host = invalidInstance.ReplaceAllString(host, "-")
	if host == "" || !kiq.ValidName(host[:1]) {
		host = "worker" + host
	}
	return fmt.Sprintf("%.100s-%d", host, os.Getpid())
}

// Handle registers the handler for a job type.
func (w *Worker) Handle(jobType string, handler HandlerFunc) { w.handlers[jobType] = handler }

// Use adds middleware; the first added runs outermost.
func (w *Worker) Use(middleware ...Middleware) { w.middleware = append(w.middleware, middleware...) }

// Handle registers a handler whose args decode into T. Args that do not
// decode fail the job permanently with code "invalid_args".
func Handle[T any](w *Worker, jobType string, handler func(ctx context.Context, job *Job, args T) error) {
	w.Handle(jobType, func(ctx context.Context, job *Job) error {
		var args T
		if err := job.Decode(&args); err != nil {
			return Permanent("invalid_args", err)
		}
		return handler(ctx, job, args)
	})
}

// order returns the queue names for one fetch.
func (w *Worker) order() []string {
	names := make([]string, 0, len(w.options.Queues))
	weighted := false
	for _, queue := range w.options.Queues {
		names = append(names, queue.Name)
		weighted = weighted || queue.Weight > 0
	}
	if !weighted {
		return names
	}
	remaining := make([]Queue, len(w.options.Queues))
	copy(remaining, w.options.Queues)
	names = names[:0]
	for len(remaining) > 0 {
		total := 0
		for _, queue := range remaining {
			total += max(1, queue.Weight)
		}
		pick := mathrand.IntN(total)
		for i, queue := range remaining {
			if pick -= max(1, queue.Weight); pick < 0 {
				names = append(names, queue.Name)
				remaining = append(remaining[:i], remaining[i+1:]...)
				break
			}
		}
	}
	return names
}

// Run fetches and runs jobs until ctx ends, then waits up to
// ShutdownTimeout for running jobs before cancelling them. It waits for
// cooperative handler cleanup, continuing lease renewal. Non-temporary fetch
// errors (including invalid/oversized successful responses and HTTP
// 400/401/403/404) stop fetching and drain jobs the same way, then return an
// error describing the failed fetch. Transport failures, deadlines, and HTTP
// 408/429/5xx retry with bounded backoff while ctx is live.
func (w *Worker) Run(ctx context.Context) error {
	jobsCtx, stopJobs := context.WithCancelCause(context.WithoutCancel(ctx))
	defer stopJobs(nil)
	slots := make(chan struct{}, w.options.Concurrency)
	var running sync.WaitGroup
	failures := 0
	var runError error
	w.log.Info("worker started", "instance", w.options.Instance, "queues", w.options.Queues, "concurrency", w.options.Concurrency)
	for ctx.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			continue
		}
		lease, err := w.options.Client.Fetch(ctx, kiq.FetchRequest{
			Instance: w.options.Instance, Queues: w.order(), Labels: w.options.Labels,
			WaitSeconds: w.options.WaitSeconds, LeaseSeconds: w.options.LeaseSeconds,
			Concurrency: w.options.Concurrency, Active: len(slots) - 1,
		})
		if err == nil {
			failures = 0
		}
		if err != nil || lease == nil {
			<-slots
			if err != nil && ctx.Err() == nil {
				if errors.Is(err, context.Canceled) {
					runError = fmt.Errorf("worker: fetching stopped: %w", err)
					break
				}
				if !client.Temporary(err) {
					runError = fmt.Errorf("worker: fetch failed; check credentials, queue permissions and fetch configuration: %w", err)
					break
				}
				failures++
				delay := fetchBackoff(failures)
				w.log.Warn("fetch failed", "error", err, "retryIn", delay)
				sleep(ctx, delay)
			}
			continue
		}
		running.Go(func() {
			defer func() { <-slots }()
			w.execute(jobsCtx, lease)
		})
	}
	done := make(chan struct{})
	go func() { running.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.options.ShutdownTimeout):
		w.log.Warn("stopping running jobs", "timeout", w.options.ShutdownTimeout)
		stopJobs(ErrShutdown)
		<-done
	}
	w.log.Info("worker stopped", "instance", w.options.Instance)
	return runError
}

func fetchBackoff(failures int) time.Duration {
	delay := time.Second << min(failures-1, 5)
	return delay/2 + mathrand.N(delay/2+1)
}

func sleep(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// call runs the handler with middleware, converting panics to failures.
func (w *Worker) call(ctx context.Context, job *Job) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = Retry("panic", fmt.Errorf("panic: %v", recovered))
		}
	}()
	handler, ok := w.handlers[job.Type]
	if !ok {
		return Defer("unknown_job_type", 0, fmt.Errorf("no handler for %q", job.Type))
	}
	for i := len(w.middleware) - 1; i >= 0; i-- {
		handler = w.middleware[i](handler)
	}
	return handler(ctx, job)
}
