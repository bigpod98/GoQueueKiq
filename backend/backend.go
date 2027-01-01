// Package backend defines the storage interface behind the kiqd engine.
// Redis is the primary implementation; the memory backend serves tests and
// single-process use. A backend stores jobs and applies each state
// transition atomically, but holds no policy: the engine supplies IDs,
// times, deadlines, and retry decisions. backendtest is the conformance
// suite every implementation must pass.
package backend

import (
	"context"
	"errors"
	"time"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Errors returned by backends. Implementations may wrap them.
var (
	ErrNotFound = errors.New("job not found")
	// ErrOperationExpired rejects an enqueue or claim older than the
	// monotonic replay cutoff advanced by Tick. It never changes job state.
	ErrOperationExpired = errors.New("operation replay window expired")
	// ErrLeaseLost means the job is not active under the presented lease,
	// because it expired, was superseded, or the job finished, and the call
	// is not a repeat of the report that finished it.
	ErrLeaseLost = errors.New("lease lost")
	// ErrCancellationRequested rejects completion under a live, matching
	// lease after cancellation was requested. The holder must report failure
	// or deferral to settle cancellation; those reports still validate fencing.
	ErrCancellationRequested = errors.New("cancellation requested")
	// ErrNotTerminal rejects deleting an unfinished job.
	ErrNotTerminal = errors.New("job is not finished")
	// ErrNotRetryable rejects manually retrying a job that is not dead or
	// cancelled.
	ErrNotRetryable = errors.New("job is not dead or cancelled")
	// ErrUniqueConflict means another unfinished job holds the unique key.
	ErrUniqueConflict = errors.New("unique key held by another job")
	// ErrInvalidCursor rejects a list cursor the backend did not issue.
	ErrInvalidCursor = errors.New("invalid cursor")
)

// Backend stores jobs. Every method that changes a job is atomic with
// respect to every other method, including across processes sharing the
// backend's storage.
//
// Times supplied by the engine must be millisecond-aligned instants with
// Unix milliseconds in [-9007199254740991, 9007199254740991], within the
// exact integer range of Redis scores. Negative times, the Unix epoch, and Go's
// zero time are supported. Finer precision and times outside this range
// are outside the backend contract. Equal index times are ordered by job ID.
//
// # Leases and reports
//
// A lease is live while its job is active under the lease ID and holder
// and the engine-supplied now is strictly before the lease deadline; at the
// deadline it has expired, whether or not Tick has run yet. Heartbeat,
// Complete, Fail, and Defer validate this atomically with their change and
// return ErrLeaseLost for an existing job whose lease is not live.
//
// Complete, Fail, and Defer are reports. A report that moves the job out of
// active records which operation it was and the state it produced. Repeating
// the same operation with the same lease and holder then succeeds without
// changes, returning the recorded state, until the job is claimed again or
// retried manually; the lease deadline does not matter for a repeat, since
// the original report was made in time. Every other call under that lease
// returns ErrLeaseLost: a different operation, any report after Tick
// expired the lease (to pending, dead, or cancelled), and any report after a
// new claim or a manual retry.
// All four lease methods return ErrNotFound if the job is absent, including
// after deletion or pruning removes its report receipt. Queue scope is an
// engine/HTTP concern; the backend checks the supplied lease and holder only.
//
// # Counters
//
// Processed counts attempts that ended: completed, failed (retrying or
// dead), cancelled, or expired by Tick. Failed counts the same minus
// completions. Deferred counts every accepted Defer. A Defer that hands the
// claim back counts neither processed nor failed; one that consumes the
// attempt (cancelled or dead) counts both. Each attempt is counted once,
// however often reports are repeated or ticks overlap.
type Backend interface {
	// Enqueue uses job.ID as an immutable operation identity and CreatedAt
	// as its operation time. Repeats return the original snapshot and created
	// flag without mutation, including unique collisions. IDs must never be
	// reused, and repeated arguments must be identical.
	// Enqueue stores a new job whose ID, timestamps, and state (pending or
	// scheduled) the engine has set. If the job has a unique key held by an
	// unfinished job, Enqueue stores nothing and returns that job and false.
	Enqueue(ctx context.Context, job kiq.Job) (kiq.Job, bool, error)
	// Claim uses LeaseID as a globally unique immutable operation identity
	// and Now as its operation time. Repeats return the original snapshot
	// (including an empty result), regardless of intervening transitions.
	// Callers must use a fresh LeaseID for each new poll.
	// Claim leases the oldest ready job from the first listed queue that is
	// not paused and has one whose requirements the labels satisfy. It
	// returns false when none is ready.
	Claim(ctx context.Context, claim Claim) (kiq.Job, bool, error)
	// Heartbeat sets a live lease's deadline (which may shorten it), records
	// non-nil progress and refreshes the holding worker's presence at now.
	// Order by engine time per lease. A time before claim or at or before
	// the last applied heartbeat is stale and changes nothing. Return the
	// effective deadline, cancellation flag and stale status atomically.
	Heartbeat(ctx context.Context, lease LeaseRef, now, deadline time.Time, progress *kiq.Progress) (kiq.HeartbeatResponse, error)
	// Complete finishes a job under a live lease successfully. If Cancel
	// atomically requested cancellation first, Complete returns ErrCancellationRequested
	// without mutation; Heartbeat still returns cancellation and Fail, Defer,
	// or Tick at lease expiry finishes it cancelled. If Complete wins first,
	// Cancel leaves it completed and repeated Complete succeeds unchanged.
	Complete(ctx context.Context, lease LeaseRef, now time.Time) error
	// Fail records a failed attempt under a live lease at failure.Now. The
	// job retries at RetryAt when it is set, the job has attempts left, and
	// cancellation was not requested; otherwise it is cancelled (if
	// requested) or dead.
	Fail(ctx context.Context, lease LeaseRef, failure Failure) (kiq.State, error)
	// Defer hands a job back under a live lease at deferral.Now without
	// consuming its attempt: the attempt counter is decremented, the
	// deferral counter incremented, and the job waits in the deferred state
	// until RunAt. When cancellation was requested the job is cancelled
	// instead; when the job has no deferrals left it is dead, recording
	// Error. Both of those consume the attempt.
	Defer(ctx context.Context, lease LeaseRef, deferral Deferral) (kiq.State, error)
	// Cancel cancels a job that is not active, or requests cancellation of an
	// active one, which its holder learns from its next heartbeat. Finished
	// jobs are returned unchanged.
	Cancel(ctx context.Context, id string, now time.Time) (kiq.Job, error)
	// Retry makes a dead or cancelled job pending again with fresh attempts.
	Retry(ctx context.Context, id string, now time.Time) (kiq.Job, error)
	// Delete removes a finished job.
	Delete(ctx context.Context, id string) error
	Get(ctx context.Context, id string) (kiq.Job, error)
	// GetByUniqueKey returns the unfinished job holding the key, read
	// atomically with the key: never a finished job or one that holds
	// another key.
	GetByUniqueKey(ctx context.Context, key string) (kiq.Job, error)
	// List pages through the jobs in one state, oldest first: by run time
	// for scheduled, pending, and retrying jobs, lease deadline for active
	// jobs, and finish time for finished jobs. Filtering by queue must not
	// cost more than the page. A page may hold fewer than Limit jobs while
	// NextCursor is set. NextCursor continues after the last entry the page
	// consumed, so a page that MaxBytes ended early is resumed without
	// omitting or repeating a job.
	List(ctx context.Context, query ListQuery) (kiq.JobList, error)
	// Tick promotes due scheduled, retrying, and deferred jobs, expires
	// leases whose deadline is at or before Now, and prunes finished jobs
	// older than the retention cutoffs, each bounded by Limit. Index entries
	// that refer to missing jobs or jobs in another state, which only
	// out-of-band changes leave, are removed without counting a transition
	// or changing the job or its current state's indexes.
	Tick(ctx context.Context, tick Tick) (TickResult, error)
	// Schedule reads the current version and template, or ErrNotFound.
	Schedule(ctx context.Context, name string) (ScheduleRecord, error)
	// Schedules returns one snapshot of all summaries, ordered by name.
	Schedules(ctx context.Context) ([]kiq.Schedule, error)
	// DueSchedules selects at most limit unpaused names due at or before
	// now, ordered by next run then name. This does not claim them.
	DueSchedules(ctx context.Context, now time.Time, limit int) ([]string, error)
	// ChangeSchedule applies the version and job checks, schedule update
	// and optional job insertion together. See ScheduleChange.
	ChangeSchedule(ctx context.Context, change ScheduleChange) (bool, error)
	// Queues summarizes every known queue: each queue a job was enqueued to
	// or that was paused. Names remain known after deletion, pruning, or
	// resuming an empty queue; there is no automatic queue retirement.
	// The result is one atomic snapshot: the names and every queue's pending
	// count, oldest job, and pause describe the same instant. The work grows
	// with the number of known queues, never with the number of jobs.
	Queues(ctx context.Context, now time.Time) ([]kiq.QueueStats, error)
	// Queue summarizes one queue like Queues, whether it is known or not,
	// also in one atomic snapshot.
	Queue(ctx context.Context, queue string, now time.Time) (kiq.QueueStats, error)
	// PauseQueue durably stops Claim from leasing the queue's jobs, for
	// every process sharing the storage, until ResumeQueue. A Claim either
	// takes effect entirely before the pause or skips the queue and still
	// considers its other queues. Pausing changes no job, lease, or unique
	// key: active jobs keep heartbeating and reporting, and enqueue, Tick,
	// cancel, retry, and delete work as usual. Pausing a paused queue
	// changes nothing and keeps its original pause time. Pausing makes the
	// queue known. It returns the queue's summary afterwards.
	PauseQueue(ctx context.Context, queue string, at time.Time) (kiq.QueueStats, error)
	// ResumeQueue lets Claim lease the queue's jobs again. Resuming a queue
	// that is not paused changes nothing and does not make it known. It
	// returns the queue's summary afterwards, with latency measured at now.
	ResumeQueue(ctx context.Context, queue string, now time.Time) (kiq.QueueStats, error)
	// Stats counts jobs, lifetime outcomes and quarantined records in one
	// atomic snapshot. With healthy indexes each job counts toward exactly
	// one state. Stale state indexes may still include quarantined records
	// until cleanup. Backends without quarantine report zero for Quarantined.
	// Separate calls to Stats, Queues, Queue, and Workers are separate snapshots.
	Stats(ctx context.Context) (kiq.Stats, error)
	// RecordWorker stores a worker's latest description, ignoring descriptions
	// older than the instance's last-seen time.
	RecordWorker(ctx context.Context, info kiq.WorkerInfo) error
	// Workers lists workers last seen at or after since in one atomic snapshot.
	// Stale records are removed by Tick, independently of listing traffic.
	// Active counts jobs in active state held by each worker ID/instance,
	// including expired leases awaiting maintenance (not the fetch-reported count).
	Workers(ctx context.Context, since time.Time) ([]kiq.WorkerInfo, error)
	Ping(ctx context.Context) error
	Close() error
}

// Claim describes a lease request.
type Claim struct {
	Queues   []string
	Labels   map[string]string
	WorkerID string
	Instance string
	LeaseID  string
	Now      time.Time
	Deadline time.Time
}

// LeaseRef identifies a lease.
type LeaseRef struct {
	JobID   string
	LeaseID string
	// WorkerID, when set, must match the lease holder.
	WorkerID string
}

// Failure describes a failed attempt.
type Failure struct {
	Error   kiq.JobError
	RetryAt *time.Time
	Now     time.Time
}

// Deferral describes a deferred attempt.
type Deferral struct {
	Reason kiq.Deferral
	// Error is recorded as the job's last error when the deferral budget is
	// spent and the job dies.
	Error kiq.JobError
	RunAt time.Time
	Now   time.Time
}

// ListQuery selects a page of jobs.
type ListQuery struct {
	State kiq.State
	// Queue, when set, restricts the page to one queue.
	Queue  string
	Limit  int
	Cursor string
	// MaxBytes, when positive, bounds the job data a page loads: the page
	// ends before the first job that would take it past MaxBytes, without
	// loading that job, but always holds at least one job when any remains.
	// Each job is charged ListJobOverhead plus its args and variable-length
	// metadata as the backend stores them, so pages near the limit may
	// differ slightly between backends.
	MaxBytes int
}

// ListJobOverhead is charged against ListQuery.MaxBytes for each job's
// identity, numbers, and times, which are small and bounded by validation.
const ListJobOverhead = 512

// Tick describes one maintenance pass.
type Tick struct {
	// ReplayBefore advances a monotonic cutoff: enqueue/claim operations
	// strictly older are rejected, even after receipts have been removed.
	// Zero leaves it unchanged. Up to Limit old receipts are removed per tick.
	// Receipts survive all job transitions, deletion and pruning until then.
	ReplayBefore time.Time
	Now          time.Time
	// CompletedBefore prunes completed and cancelled jobs finished earlier.
	CompletedBefore time.Time
	// DeadBefore prunes dead jobs finished earlier.
	DeadBefore time.Time
	// WorkersBefore prunes workers last seen strictly earlier; zero disables it.
	WorkersBefore time.Time
	// Limit bounds each step, including worker pruning; zero uses 1000.
	Limit int
}

// TickResult counts the jobs and worker records a Tick changed.
type TickResult struct {
	Promoted      int
	Expired       int
	Pruned        int
	WorkersPruned int
	// Recurring counts jobs added by Engine.Tick after backend maintenance.
	Recurring int
}

// Matches reports whether labels satisfy every requirement.
func Matches(requires, labels map[string]string) bool {
	for key, value := range requires {
		if labels[key] != value {
			return false
		}
	}
	return true
}

// DefaultTickLimit is used when Tick.Limit is zero.
const DefaultTickLimit = 1000
