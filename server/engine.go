// Package server provides the queue engine, a trusted in-process client
// and the authenticated HTTP API served by kiqd. Both clients use the same
// engine policy and storage transitions.
package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Defaults for Config fields left zero.
const (
	DefaultCompletedRetention = 24 * time.Hour
	DefaultDeadRetention      = 30 * 24 * time.Hour
	DefaultTickInterval       = time.Second
	DefaultWorkerTTL          = 5 * time.Minute
	// MaxMessageLength limits heartbeat, fail and defer request messages
	// in Unicode code points.
	MaxMessageLength = 1000
	// pollInterval bounds how long a long-polling fetch waits before
	// claiming again, covering jobs enqueued through other replicas.
	pollInterval = time.Second
)

// InvalidError is a request that fails validation.
type InvalidError struct{ Reason string }

func (e *InvalidError) Error() string { return e.Reason }

func invalid(format string, args ...any) error {
	return &InvalidError{Reason: fmt.Sprintf(format, args...)}
}

// Config configures an Engine.
type Config struct {
	Backend backend.Backend
	Log     *slog.Logger
	// Now returns the current time; nil uses time.Now.
	Now func() time.Time
	// ArgsLimit bounds job args in bytes; zero uses kiq.DefaultArgsLimit.
	ArgsLimit int
	// CompletedRetention keeps completed and cancelled jobs this long.
	CompletedRetention time.Duration
	// DeadRetention keeps dead jobs this long.
	DeadRetention time.Duration
	TickInterval  time.Duration
	// WorkerTTL is how long a worker is listed after its last fetch or successful heartbeat.
	WorkerTTL time.Duration
	// ListBytes bounds the jobs of one list page, both the stored data a
	// backend loads for it and their JSON; zero uses DefaultListBytes.
	ListBytes int
}

// Engine applies queue policy: IDs, validation, leases, backoff, long
// polling, and periodic maintenance. Several engines may share a backend.
type Engine struct {
	backend backend.Backend
	log     *slog.Logger
	now     func() time.Time
	config  Config

	mu        sync.Mutex
	wake      chan struct{}
	fetchCtx  context.Context
	stopFetch context.CancelFunc
}

// Validate rejects unsafe configuration. Zero fields select defaults.
func (c Config) Validate() error {
	for _, field := range []struct {
		name  string
		value time.Duration
	}{
		{"CompletedRetention", c.CompletedRetention}, {"DeadRetention", c.DeadRetention},
		{"TickInterval", c.TickInterval}, {"WorkerTTL", c.WorkerTTL},
	} {
		if field.value < 0 {
			return fmt.Errorf("%s must not be negative", field.name)
		}
	}
	if c.ListBytes < 0 {
		return errors.New("ListBytes must not be negative")
	}
	if c.ArgsLimit < 0 {
		return errors.New("ArgsLimit must not be negative")
	}
	return nil
}

// NewEngine creates an engine. It panics for invalid configuration; callers
// accepting external configuration should call Config.Validate first.
func NewEngine(config Config) *Engine {
	if err := config.Validate(); err != nil {
		panic(err)
	}
	config.ArgsLimit = cmp.Or(config.ArgsLimit, kiq.DefaultArgsLimit)
	config.CompletedRetention = cmp.Or(config.CompletedRetention, DefaultCompletedRetention)
	config.DeadRetention = cmp.Or(config.DeadRetention, DefaultDeadRetention)
	config.TickInterval = cmp.Or(config.TickInterval, DefaultTickInterval)
	config.WorkerTTL = cmp.Or(config.WorkerTTL, DefaultWorkerTTL)
	config.ListBytes = cmp.Or(config.ListBytes, DefaultListBytes)
	fetchCtx, stopFetch := context.WithCancel(context.Background())
	engine := &Engine{fetchCtx: fetchCtx, stopFetch: stopFetch, backend: config.Backend, log: config.Log, now: config.Now, config: config, wake: make(chan struct{})}
	if engine.log == nil {
		engine.log = slog.New(slog.DiscardHandler)
	}
	if engine.now == nil {
		engine.now = time.Now
	}
	return engine
}

// StopFetching interrupts fetches during shutdown without cancelling mutations.
// It is safe to call repeatedly. An engine cannot resume fetching afterward.
func (e *Engine) StopFetching() { e.stopFetch() }

// clock returns the current time at the millisecond precision backends store.
func (e *Engine) clock() time.Time { return e.now().UTC().Truncate(time.Millisecond) }

// signal wakes long-polling fetches after jobs may have become ready.
func (e *Engine) signal() {
	e.mu.Lock()
	close(e.wake)
	e.wake = make(chan struct{})
	e.mu.Unlock()
}

func (e *Engine) woken() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.wake
}

// Enqueue creates a job, or returns the unfinished job holding its unique
// key.
func (e *Engine) Enqueue(ctx context.Context, request kiq.EnqueueRequest) (kiq.EnqueueResponse, error) {
	if err := request.Validate(e.config.ArgsLimit); err != nil {
		return kiq.EnqueueResponse{}, invalid("%s", err)
	}
	job := newJob(request, e.clock())
	stored, created, err := e.backend.Enqueue(ctx, job)
	if err != nil {
		return kiq.EnqueueResponse{}, err
	}
	if created && stored.State == kiq.StatePending {
		e.signal()
	}
	return kiq.EnqueueResponse{Job: stored, Created: created}, nil
}

// newJob supplies the same IDs, defaults and timestamps for regular
// enqueues and schedule occurrences.
func newJob(request kiq.EnqueueRequest, now time.Time) kiq.Job {
	job := kiq.Job{
		ID: kiq.NewID(now), Queue: request.Queue, Type: request.Type, Args: request.Args,
		UniqueKey: request.UniqueKey, Requires: request.Requires, State: kiq.StatePending,
		MaxAttempts: cmp.Or(request.MaxAttempts, kiq.DefaultMaxAttempts), MaxDeferrals: cmp.Or(request.MaxDeferrals, kiq.DefaultMaxDeferrals),
		TimeoutSeconds: request.TimeoutSeconds,
		CreatedAt:      now, RunAt: now,
	}
	if len(job.Args) == 0 {
		job.Args = json.RawMessage("null")
	}
	if request.RunAt != nil && request.RunAt.After(now) {
		job.RunAt = request.RunAt.UTC().Truncate(time.Millisecond)
		job.State = kiq.StateScheduled
	}
	return job
}

func leaseDuration(seconds int) (time.Duration, error) {
	if seconds == 0 {
		return kiq.DefaultLeaseSeconds * time.Second, nil
	}
	if seconds < kiq.MinLeaseSeconds || seconds > kiq.MaxLeaseSeconds {
		return 0, invalid("leaseSeconds must be between %d and %d", kiq.MinLeaseSeconds, kiq.MaxLeaseSeconds)
	}
	return time.Duration(seconds) * time.Second, nil
}

func validateFetch(request kiq.FetchRequest) error {
	if len(request.Queues) == 0 || len(request.Queues) > kiq.MaxFetchQueues {
		return invalid("queues must list 1-%d queues", kiq.MaxFetchQueues)
	}
	for _, queue := range request.Queues {
		if !kiq.ValidName(queue) {
			return invalid("invalid queue %q", queue)
		}
	}
	if request.Instance != "" && !kiq.ValidName(request.Instance) {
		return invalid("invalid instance %q", request.Instance)
	}
	if request.WaitSeconds < 0 || request.WaitSeconds > kiq.MaxWaitSeconds {
		return invalid("waitSeconds must be between 0 and %d", kiq.MaxWaitSeconds)
	}
	if request.Concurrency < 0 || request.Active < 0 {
		return invalid("concurrency and active must not be negative")
	}
	if err := kiq.ValidateLabels(request.Labels); err != nil {
		return invalid("%s", err)
	}
	return nil
}

func redactLease(message, leaseID string) string {
	if leaseID != "" {
		message = strings.ReplaceAll(message, leaseID, "[redacted]")
	}
	return message
}

// A failed claim can include its generated credential in a storage
// diagnostic. Keep errors.Is/As working without printing the credential.
type claimError struct {
	message string
	cause   error
}

func (e *claimError) Error() string { return e.message }
func (e *claimError) Unwrap() error { return e.cause }

// Fetch claims a job for the worker, long-polling up to WaitSeconds. It
// returns nil when no job became ready in time.
func (e *Engine) Fetch(ctx context.Context, workerID string, request kiq.FetchRequest) (*kiq.Lease, error) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(e.fetchCtx, cancel)
	defer stop()
	defer cancel()
	if e.fetchCtx.Err() != nil {
		return nil, e.fetchCtx.Err()
	}
	if err := validateFetch(request); err != nil {
		return nil, err
	}
	duration, err := leaseDuration(request.LeaseSeconds)
	if err != nil {
		return nil, err
	}
	info := kiq.WorkerInfo{
		WorkerID: workerID, Instance: request.Instance, Queues: request.Queues, Labels: request.Labels,
		Concurrency: request.Concurrency, Active: request.Active, LastSeen: e.clock(),
	}
	if err := e.backend.RecordWorker(ctx, info); err != nil && !contextInterrupted(ctx, err) {
		e.log.Warn("record worker", "workerId", workerID, "error", err)
	}
	waitUntil := time.Now().Add(time.Duration(request.WaitSeconds) * time.Second)
	for {
		// Cancellation can race with a wake-up or arrive during presence
		// recording. A nonblocking backend may ignore the context.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := e.fetchCtx.Err(); err != nil {
			return nil, err
		}
		woken := e.woken()
		now := e.clock()
		claim := backend.Claim{
			Queues: request.Queues, Labels: request.Labels, WorkerID: workerID, Instance: request.Instance,
			LeaseID: kiq.NewToken(), Now: now, Deadline: now.Add(duration),
		}
		job, ok, err := e.backend.Claim(ctx, claim)
		if err != nil {
			// Neither client receives the lease ID when a claim fails.
			diagnostic := err.Error()
			if message := redactLease(diagnostic, claim.LeaseID); message != diagnostic {
				return nil, &claimError{message: message, cause: err}
			}
			return nil, err
		}
		if ok {
			return &kiq.Lease{Job: job, LeaseID: claim.LeaseID, Deadline: claim.Deadline, HeartbeatSeconds: heartbeatSeconds(duration)}, nil
		}
		remaining := time.Until(waitUntil)
		if remaining <= 0 {
			return nil, nil
		}
		timer := time.NewTimer(min(remaining, pollInterval))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-woken:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// contextInterrupted distinguishes expected interruption from an unrelated
// backend failure, including backend timeouts while the context is still live.
func contextInterrupted(ctx context.Context, err error) bool {
	return ctx.Err() != nil && errors.Is(err, ctx.Err())
}

// A quarter lease leaves a full interval after two missed renewal attempts.
func heartbeatSeconds(lease time.Duration) int { return max(1, int(lease/time.Second)/4) }

func validateMessage(message string) error {
	if !utf8.ValidString(message) {
		return invalid("message must be valid UTF-8")
	}
	if utf8.RuneCountInString(message) > MaxMessageLength {
		return invalid("message must be at most %d characters", MaxMessageLength)
	}
	return nil
}

func validateJobError(code, message string) error {
	if !kiq.ValidCode(code) {
		return invalid("code must match ^[a-z0-9_]{1,64}$")
	}
	return validateMessage(message)
}

// Heartbeat orders renewals by engine time. Storage returns the effective
// deadline even when a later renewal has already committed.
func (e *Engine) Heartbeat(ctx context.Context, lease backend.LeaseRef, request kiq.HeartbeatRequest) (kiq.HeartbeatResponse, error) {
	if request.LeaseSeconds == 0 {
		return kiq.HeartbeatResponse{}, invalid("leaseSeconds is required on every heartbeat")
	}
	duration, err := leaseDuration(request.LeaseSeconds)
	if err != nil {
		return kiq.HeartbeatResponse{}, err
	}
	if err := validateMessage(request.Message); err != nil {
		return kiq.HeartbeatResponse{}, err
	}
	now := e.clock()
	var progress *kiq.Progress
	if request.Progress != nil {
		fraction := *request.Progress
		if math.IsNaN(fraction) || fraction < 0 || fraction > 1 {
			return kiq.HeartbeatResponse{}, invalid("progress must be between 0 and 1")
		}
		progress = &kiq.Progress{Fraction: fraction, Message: request.Message, UpdatedAt: now}
	}
	return e.backend.Heartbeat(ctx, lease, now, now.Add(duration), progress)
}

// Complete finishes a job successfully.
func (e *Engine) Complete(ctx context.Context, lease backend.LeaseRef) error {
	return e.backend.Complete(ctx, lease, e.clock())
}

// Fail records a failed attempt and schedules a retry when it is retryable.
func (e *Engine) Fail(ctx context.Context, lease backend.LeaseRef, request kiq.FailRequest) (kiq.State, error) {
	if err := validateJobError(request.Code, request.Message); err != nil {
		return "", err
	}
	if request.RetryInSeconds != nil && (*request.RetryInSeconds < 0 || *request.RetryInSeconds > kiq.MaxTimeoutSeconds) {
		return "", invalid("retryInSeconds must be between 0 and %d", kiq.MaxTimeoutSeconds)
	}
	job, err := e.backend.Get(ctx, lease.JobID)
	if err != nil {
		return "", err
	}
	now := e.clock()
	failure := backend.Failure{Error: kiq.JobError{Code: request.Code, Message: request.Message, Attempt: job.Attempt, At: now}, Now: now}
	if request.Retryable {
		delay := kiq.Backoff(job.Attempt)
		if request.RetryInSeconds != nil {
			delay = time.Duration(*request.RetryInSeconds) * time.Second
		}
		retryAt := now.Add(delay)
		failure.RetryAt = &retryAt
	}
	return e.backend.Fail(ctx, lease, failure)
}

// Defer hands a job back without consuming its attempt and schedules it to
// run again after the requested delay, within the job's deferral budget.
func (e *Engine) Defer(ctx context.Context, lease backend.LeaseRef, request kiq.DeferRequest) (kiq.State, error) {
	if err := validateJobError(request.Code, request.Message); err != nil {
		return "", err
	}
	if request.DeferInSeconds < 0 || request.DeferInSeconds > kiq.MaxTimeoutSeconds {
		return "", invalid("deferInSeconds must be between 0 and %d", kiq.MaxTimeoutSeconds)
	}
	job, err := e.backend.Get(ctx, lease.JobID)
	if err != nil {
		return "", err
	}
	now := e.clock()
	delay := time.Duration(cmp.Or(request.DeferInSeconds, kiq.DefaultDeferSeconds)) * time.Second
	exhausted := fmt.Sprintf("deferred more than %d times", job.MaxDeferrals)
	if request.Message != "" {
		exhausted += ": " + request.Message
	}
	deferral := backend.Deferral{
		Reason: kiq.Deferral{Code: request.Code, Message: request.Message, At: now},
		Error:  kiq.JobError{Code: request.Code, Message: exhausted, Attempt: job.Attempt, At: now},
		RunAt:  now.Add(delay), Now: now,
	}
	return e.backend.Defer(ctx, lease, deferral)
}

// Cancel cancels a job, or asks its worker to stop if it is running.
func (e *Engine) Cancel(ctx context.Context, id string) (kiq.Job, error) {
	return e.backend.Cancel(ctx, id, e.clock())
}

// Retry makes a dead or cancelled job pending again with fresh attempts.
func (e *Engine) Retry(ctx context.Context, id string) (kiq.Job, error) {
	job, err := e.backend.Retry(ctx, id, e.clock())
	if err == nil {
		e.signal()
	}
	return job, err
}

// Delete removes a finished job.
func (e *Engine) Delete(ctx context.Context, id string) error { return e.backend.Delete(ctx, id) }

// Get returns a job.
func (e *Engine) Get(ctx context.Context, id string) (kiq.Job, error) { return e.backend.Get(ctx, id) }

// GetByUniqueKey returns the unfinished job holding a unique key.
func (e *Engine) GetByUniqueKey(ctx context.Context, key string) (kiq.Job, error) {
	if !kiq.ValidUniqueKey(key) {
		return kiq.Job{}, invalid("invalid unique key")
	}
	return e.backend.GetByUniqueKey(ctx, key)
}

// Limits for List.
const (
	DefaultListLimit = 50
	MaxListLimit     = 500
	// DefaultListBytes bounds the JSON of the jobs in one list page. Clients
	// accept 64 MiB by default, which leaves room for a page holding a single
	// job larger than this.
	DefaultListBytes = 16 << 20
)

// List returns a page of jobs in one state. A page ends early, with a
// cursor for the rest, once its jobs' stored data or JSON would exceed
// ListBytes; it always holds at least one job, so a job larger than the
// budget is listed alone.
func (e *Engine) List(ctx context.Context, query backend.ListQuery) (kiq.JobList, error) {
	if !query.State.Valid() {
		return kiq.JobList{}, invalid("state must be one of %v", kiq.States)
	}
	if query.Queue != "" && !kiq.ValidName(query.Queue) {
		return kiq.JobList{}, invalid("invalid queue %q", query.Queue)
	}
	if query.Limit == 0 {
		query.Limit = DefaultListLimit
	}
	if query.Limit < 1 || query.Limit > MaxListLimit {
		return kiq.JobList{}, invalid("limit must be between 1 and %d", MaxListLimit)
	}
	// The backend stops loading at the budget. Escaping can still make the
	// loaded jobs' JSON larger than their stored data, so measure that too.
	query.MaxBytes = e.config.ListBytes
	sizes := map[string]int{}
	for {
		list, err := e.backend.List(ctx, query)
		if errors.Is(err, backend.ErrInvalidCursor) {
			return kiq.JobList{}, invalid("invalid cursor")
		}
		if err != nil {
			return kiq.JobList{}, err
		}
		fit, err := fitting(list.Jobs, e.config.ListBytes, sizes)
		if err != nil || fit == len(list.Jobs) {
			return list, err
		}
		// Ask again for only the jobs that fit, so the backend issues the
		// cursor that follows them. fit shrinks on every pass and a single
		// job always fits, so this ends.
		query.Limit = fit
	}
}

// fitting returns how many leading jobs fit in budget bytes of JSON, at
// least one. sizes caches each job's size by ID across passes; a job that
// changed in between is off by at most its small mutable fields.
func fitting(jobs []kiq.Job, budget int, sizes map[string]int) (int, error) {
	size := 0
	for i, job := range jobs {
		if _, ok := sizes[job.ID]; !ok {
			data, err := json.Marshal(job)
			if err != nil {
				// The HTTP handler logs this error. JSON errors can quote
				// bytes from malformed stored arguments.
				return 0, errors.New("cannot encode job for list")
			}
			sizes[job.ID] = len(data) + 1
		}
		size += sizes[job.ID]
		if size > budget && i > 0 {
			return i, nil
		}
	}
	return len(jobs), nil
}

// Queues summarizes every known queue.
func (e *Engine) Queues(ctx context.Context) ([]kiq.QueueStats, error) {
	return e.backend.Queues(ctx, e.clock())
}

// Queue summarizes one queue, including whether it is paused. Unknown
// queues are reported empty and not paused.
func (e *Engine) Queue(ctx context.Context, queue string) (kiq.QueueStats, error) {
	if !kiq.ValidName(queue) {
		return kiq.QueueStats{}, invalid("invalid queue %q", queue)
	}
	return e.backend.Queue(ctx, queue, e.clock())
}

// PauseQueue stops every engine sharing the backend from leasing the
// queue's jobs until ResumeQueue. Active jobs are not affected. Pausing is
// idempotent and keeps the original pause time. It is separate from
// StopFetching, which ends one engine's fetches for good.
func (e *Engine) PauseQueue(ctx context.Context, queue string) (kiq.QueueStats, error) {
	if !kiq.ValidName(queue) {
		return kiq.QueueStats{}, invalid("invalid queue %q", queue)
	}
	return e.backend.PauseQueue(ctx, queue, e.clock())
}

// ResumeQueue lets fetches lease the queue's jobs again and wakes this
// engine's long polls; other replicas notice within their poll interval.
// Resuming a queue that is not paused changes nothing.
func (e *Engine) ResumeQueue(ctx context.Context, queue string) (kiq.QueueStats, error) {
	if !kiq.ValidName(queue) {
		return kiq.QueueStats{}, invalid("invalid queue %q", queue)
	}
	stats, err := e.backend.ResumeQueue(ctx, queue, e.clock())
	if err == nil {
		e.signal()
	}
	return stats, err
}

// Stats counts jobs.
func (e *Engine) Stats(ctx context.Context) (kiq.Stats, error) { return e.backend.Stats(ctx) }

// Workers lists recently seen workers.
func (e *Engine) Workers(ctx context.Context) ([]kiq.WorkerInfo, error) {
	return e.backend.Workers(ctx, e.clock().Add(-e.config.WorkerTTL))
}

// Ping checks the backend.
func (e *Engine) Ping(ctx context.Context) error { return e.backend.Ping(ctx) }

// Tick runs one maintenance pass.
func (e *Engine) Tick(ctx context.Context) (backend.TickResult, error) {
	now := e.clock()
	result, err := e.backend.Tick(ctx, backend.Tick{
		Now: now, CompletedBefore: now.Add(-e.config.CompletedRetention), DeadBefore: now.Add(-e.config.DeadRetention),
		WorkersBefore: now.Add(-e.config.WorkerTTL),
		ReplayBefore:  now.Add(-24 * time.Hour),
	})
	if err != nil {
		return result, err
	}
	if result.Promoted > 0 || result.Expired > 0 {
		e.signal()
	}
	result.Recurring, err = e.tickSchedules(ctx, now)
	return result, err
}

// Run ticks every TickInterval until ctx ends. Ticks are safe to run in
// every replica concurrently.
func (e *Engine) Run(ctx context.Context) {
	ticker := time.NewTicker(e.config.TickInterval)
	defer ticker.Stop()
ticks:
	for {
		// With one-second schedules a little jitter around the regular
		// one-second tick can put two occurrences in the same pass.
		// Check schedules halfway through, without doubling lease,
		// retention and other maintenance work.
		var halfway <-chan time.Time
		if e.config.TickInterval >= time.Second {
			halfway = time.After(e.config.TickInterval / 2)
		}
		result, err := e.Tick(ctx)
		switch {
		case err != nil && ctx.Err() == nil:
			e.log.Error("tick", "error", err)
		case result.Expired > 0:
			e.log.Info("leases expired", "expired", result.Expired, "promoted", result.Promoted, "pruned", result.Pruned)
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				continue ticks
			case <-halfway:
				if _, err := e.tickSchedules(ctx, e.clock()); err != nil && ctx.Err() == nil {
					e.log.Error("schedule tick", "error", err)
				}
			}
		}
	}
}
