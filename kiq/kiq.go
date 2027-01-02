// Package kiq defines the job model and wire types shared by the kiqd server,
// its storage backends, the HTTP client, and the worker runtime. See
// docs/design.md for the delivery semantics and api/http.md for the contract.
package kiq

import (
	"encoding/json"
	"time"
)

// State is a job's lifecycle state.
type State string

const (
	// StateScheduled jobs wait for their run time.
	StateScheduled State = "scheduled"
	// StatePending jobs are ready to be claimed by a worker.
	StatePending State = "pending"
	// StateActive jobs are leased to a worker.
	StateActive State = "active"
	// StateRetrying jobs failed and wait for their retry time.
	StateRetrying State = "retrying"
	// StateDeferred jobs were handed back by a worker that could not start
	// them yet and wait for their run time; the attempt was not consumed.
	StateDeferred State = "deferred"
	// StateCompleted jobs succeeded.
	StateCompleted State = "completed"
	// StateDead jobs failed permanently or ran out of attempts.
	StateDead State = "dead"
	// StateCancelled jobs were cancelled before they finished.
	StateCancelled State = "cancelled"
)

// States lists every state in lifecycle order.
var States = []State{StateScheduled, StatePending, StateActive, StateRetrying, StateDeferred, StateCompleted, StateDead, StateCancelled}

// Valid reports whether s is a known state.
func (s State) Valid() bool {
	for _, known := range States {
		if s == known {
			return true
		}
	}
	return false
}

// Terminal reports whether a job in this state will not run again unless it
// is retried manually.
func (s State) Terminal() bool {
	return s == StateCompleted || s == StateDead || s == StateCancelled
}

// Job is a unit of work. Args are opaque JSON interpreted by the handler
// registered for Type. Payloads must not carry long-lived credentials or
// expiring URLs; handlers obtain scoped access when they run.
type Job struct {
	ID        string            `json:"id"`
	Queue     string            `json:"queue"`
	Type      string            `json:"type"`
	Args      json.RawMessage   `json:"args"`
	UniqueKey string            `json:"uniqueKey,omitempty"`
	Requires  map[string]string `json:"requires,omitempty"`
	State     State             `json:"state"`
	// Attempt counts claims, including the current one while active.
	// Deferring a job gives its claim back.
	Attempt     int `json:"attempt"`
	MaxAttempts int `json:"maxAttempts"`
	// Deferrals counts how often workers deferred the job; MaxDeferrals
	// bounds it separately from attempts.
	Deferrals    int `json:"deferrals,omitempty"`
	MaxDeferrals int `json:"maxDeferrals"`
	// TimeoutSeconds bounds one attempt's execution; zero means no limit.
	TimeoutSeconds  int        `json:"timeoutSeconds,omitempty"`
	CreatedAt       time.Time  `json:"createdAt"`
	RunAt           time.Time  `json:"runAt"`
	StartedAt       *time.Time `json:"startedAt,omitempty"`
	FinishedAt      *time.Time `json:"finishedAt,omitempty"`
	CancelRequested bool       `json:"cancelRequested,omitempty"`
	Progress        *Progress  `json:"progress,omitempty"`
	LastError       *JobError  `json:"lastError,omitempty"`
	LastDeferral    *Deferral  `json:"lastDeferral,omitempty"`
	// WorkerID and Instance identify the current or last lease holder.
	WorkerID      string     `json:"workerId,omitempty"`
	Instance      string     `json:"instance,omitempty"`
	LeaseDeadline *time.Time `json:"leaseDeadline,omitempty"`
	// LeaseID is the fencing token of the current or last lease. It is a
	// bearer credential for the lease and is only sent to its holder.
	LeaseID string `json:"-"`
}

// Progress is the latest progress a running job reported.
type Progress struct {
	// Fraction is between 0 and 1.
	Fraction  float64   `json:"fraction"`
	Message   string    `json:"message,omitempty"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// JobError describes an attempt's failure.
type JobError struct {
	Code    string    `json:"code"`
	Message string    `json:"message,omitempty"`
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
}

// Deferral describes why a worker last handed a job back.
type Deferral struct {
	Code    string    `json:"code"`
	Message string    `json:"message,omitempty"`
	At      time.Time `json:"at"`
}

// EnqueueRequest creates a job.
type EnqueueRequest struct {
	Queue string          `json:"queue"`
	Type  string          `json:"type"`
	Args  json.RawMessage `json:"args,omitempty"`
	// UniqueKey makes enqueueing idempotent: while a job with the key is
	// unfinished, enqueueing again returns that job instead of a new one.
	UniqueKey string `json:"uniqueKey,omitempty"`
	// Requires restricts the job to workers whose labels include every pair.
	Requires map[string]string `json:"requires,omitempty"`
	// RunAt delays the job; nil or a past time makes it ready immediately.
	RunAt *time.Time `json:"runAt,omitempty"`
	// MaxAttempts defaults to DefaultMaxAttempts.
	MaxAttempts int `json:"maxAttempts,omitempty"`
	// MaxDeferrals defaults to DefaultMaxDeferrals.
	MaxDeferrals   int `json:"maxDeferrals,omitempty"`
	TimeoutSeconds int `json:"timeoutSeconds,omitempty"`
}

// EnqueueResponse returns the job and whether this request created it.
type EnqueueResponse struct {
	Job     Job  `json:"job"`
	Created bool `json:"created"`
}

// FetchRequest asks for a job from the listed queues, tried in order.
type FetchRequest struct {
	// Instance distinguishes processes sharing one worker credential.
	Instance string            `json:"instance,omitempty"`
	Queues   []string          `json:"queues"`
	Labels   map[string]string `json:"labels,omitempty"`
	// WaitSeconds long-polls for up to this long when no job is ready.
	WaitSeconds int `json:"waitSeconds,omitempty"`
	// LeaseSeconds is the lease length; heartbeats extend it.
	LeaseSeconds int `json:"leaseSeconds,omitempty"`
	// Concurrency and Active describe the worker for operators.
	Concurrency int `json:"concurrency,omitempty"`
	Active      int `json:"active,omitempty"`
}

// Lease is a claimed job. Every lease operation must present LeaseID.
type Lease struct {
	Job              Job       `json:"job"`
	LeaseID          string    `json:"leaseId"`
	Deadline         time.Time `json:"deadline"`
	HeartbeatSeconds int       `json:"heartbeatSeconds"`
	// LocalDeadline is set by the client from its monotonic fetch start
	// time. It includes long-poll and response latency; never serialized.
	LocalDeadline time.Time `json:"-"`
}

// HeartbeatRequest extends a lease and optionally reports progress.
type HeartbeatRequest struct {
	Progress *float64 `json:"progress,omitempty"`
	// Message accompanies Progress; without Progress it is validated but not stored.
	Message string `json:"message,omitempty"`
	// LeaseSeconds is required on every heartbeat (15–600 seconds).
	LeaseSeconds int `json:"leaseSeconds,omitempty"`
}

// HeartbeatResponse returns the current deadline. Cancel asks the holder to
// stop and report failure.
type HeartbeatResponse struct {
	Deadline time.Time `json:"deadline"`
	Cancel   bool      `json:"cancel"`
	// Stale means the heartbeat was superseded. Honor Cancel, but do
	// not start a new local lease budget from this request.
	Stale bool `json:"stale,omitempty"`
}

// FailRequest reports a failed attempt.
type FailRequest struct {
	Code      string `json:"code"`
	Message   string `json:"message,omitempty"`
	Retryable bool   `json:"retryable"`
	// RetryInSeconds overrides the default backoff for a retryable failure.
	RetryInSeconds *int `json:"retryInSeconds,omitempty"`
}

// FailResponse returns the state the job moved to.
type FailResponse struct {
	State State `json:"state"`
}

// DeferRequest hands a job back without consuming its attempt, because the
// handler could not start it yet.
type DeferRequest struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	// DeferInSeconds is how long to wait; zero uses DefaultDeferSeconds.
	DeferInSeconds int `json:"deferInSeconds,omitempty"`
}

// DeferResponse returns the state the job moved to: deferred, or dead or
// cancelled when the deferral budget is spent or cancellation was requested.
type DeferResponse struct {
	State State `json:"state"`
}

// JobList is one page of jobs.
type JobList struct {
	Jobs       []Job  `json:"jobs"`
	NextCursor string `json:"nextCursor,omitempty"`
}

// QueueStats summarizes a queue's ready jobs and whether it is paused.
type QueueStats struct {
	Name    string `json:"name"`
	Pending int64  `json:"pending"`
	// LatencySeconds is how long the oldest ready job has waited. It keeps
	// growing while the queue is paused.
	LatencySeconds float64 `json:"latencySeconds"`
	// Paused reports that an administrator paused the queue: no new leases
	// are issued from it until it is resumed.
	Paused bool `json:"paused"`
	// PausedAt is when the queue was paused; it is absent when not paused.
	PausedAt *time.Time `json:"pausedAt,omitempty"`
}

// Stats counts jobs by state, quarantined records, and lifetime outcomes.
type Stats struct {
	States    map[State]int64 `json:"states"`
	Processed int64           `json:"processed"`
	Failed    int64           `json:"failed"`
	// Deferred counts deferrals, which are neither processed nor failed
	// attempts.
	Deferred int64 `json:"deferred"`
	// Quarantined counts the job records currently set aside because their
	// stored data is damaged. Stale state indexes can include these records
	// until cleanup. The count falls when records leave quarantine. Older
	// servers omit this field, which decodes as zero.
	Quarantined int64 `json:"quarantined"`
}

// WorkerInfo describes a recently seen worker process.
type WorkerInfo struct {
	WorkerID    string            `json:"workerId"`
	Instance    string            `json:"instance,omitempty"`
	Queues      []string          `json:"queues"`
	Labels      map[string]string `json:"labels,omitempty"`
	Concurrency int               `json:"concurrency,omitempty"`
	Active      int               `json:"active"`
	LastSeen    time.Time         `json:"lastSeen"`
}

// QueuesResponse summarizes the known queues.
type QueuesResponse struct {
	Queues []QueueStats `json:"queues"`
}

// WorkersResponse lists recently seen workers.
type WorkersResponse struct {
	Workers []WorkerInfo `json:"workers"`
}

// ErrorResponse is the error body returned by matched API handlers.
// Unmatched paths and unsupported methods return plain-text routing errors.
type ErrorResponse struct {
	Error string `json:"error"`
	// Message explains invalid requests; clients must not parse it.
	Message string `json:"message,omitempty"`
}

// Error codes returned by the HTTP API.
const (
	CodeInvalidRequest        = "invalid_request"
	CodeUnauthorized          = "unauthorized"
	CodeForbidden             = "forbidden"
	CodeNotFound              = "not_found"
	CodeLeaseLost             = "lease_lost"
	CodeCancellationRequested = "cancellation_requested"
	CodeNotTerminal           = "not_terminal"
	CodeNotRetryable          = "not_retryable"
	CodeUniqueConflict        = "unique_conflict"
	CodeScheduleBusy          = "schedule_busy"
	CodeScheduleChanged       = "schedule_changed"
	CodeUnavailable           = "unavailable"
)

// Failure codes recorded by the server rather than reported by workers.
const (
	FailureLeaseExpired = "lease_expired"
	FailureCancelled    = "cancelled"
)
