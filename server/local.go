package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/internal/clientutil"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// LocalClient calls an Engine directly. It has unrestricted access to every
// queue. Use client.New and kiqd for callers that need access controls.
// A LocalClient is safe for concurrent use.
type LocalClient struct {
	engine   *Engine
	workerID string
}

// NewLocalClient binds a trusted caller to a lease holder ID. Choose an ID
// distinct from other workers and HTTP credentials. The caller owns the
// engine and backend. Run Engine.Run on at least one engine per deployment
// for scheduled work, retries, lease recovery and cleanup.
func NewLocalClient(engine *Engine, workerID string) (*LocalClient, error) {
	if engine == nil || clientutil.IsNil(engine.backend) {
		return nil, errors.New("local client: an engine with a backend is required")
	}
	if !kiq.ValidName(workerID) {
		return nil, errors.New("local client: invalid worker ID")
	}
	return &LocalClient{engine: engine, workerID: workerID}, nil
}

// apiError gives both transports the same error codes and retry semantics.
// Backend diagnostics may contain credentials, so never expose them here.
func apiError(err error) *client.Error {
	var invalidError *InvalidError
	switch {
	case errors.As(err, &invalidError):
		return &client.Error{Status: http.StatusBadRequest, Code: kiq.CodeInvalidRequest, Message: invalidError.Reason}
	case errors.Is(err, backend.ErrNotFound):
		return &client.Error{Status: http.StatusNotFound, Code: kiq.CodeNotFound}
	case errors.Is(err, backend.ErrLeaseLost):
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeLeaseLost}
	case errors.Is(err, backend.ErrCancellationRequested):
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeCancellationRequested}
	case errors.Is(err, backend.ErrNotTerminal):
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeNotTerminal}
	case errors.Is(err, backend.ErrNotRetryable):
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeNotRetryable}
	case errors.Is(err, backend.ErrScheduleChanged):
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeScheduleChanged}
	case errors.Is(err, backend.ErrScheduleBusy):
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeScheduleBusy}
	case errors.Is(err, backend.ErrUniqueConflict):
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeUniqueConflict}
	default:
		return &client.Error{Status: http.StatusServiceUnavailable, Code: kiq.CodeUnavailable}
	}
}

// Only log the operation name and a redacted diagnostic, never arguments
// or a concrete job/lease path. Expected context interruptions are handled
// by the caller before reaching this point.
func (c *LocalClient) fault(operation, leaseID string, err error) error {
	failure := apiError(err)
	if failure.Code == kiq.CodeUnavailable {
		c.engine.log.Error("request failed", "operation", operation, "error", redactLease(err.Error(), leaseID))
	}
	return failure
}

// Check cancellation before dispatch even for backends such as memory
// that do not block on I/O. Preserve successful mutation acknowledgements.
func localCall[T any](ctx context.Context, c *LocalClient, operation, leaseID string, call func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, clientutil.RequestTimeout)
	defer cancel()
	result, err := call(ctx)
	if err == nil {
		return result, nil
	}
	if contextInterrupted(ctx, err) {
		return zero, ctx.Err()
	}
	return zero, c.fault(operation, leaseID, err)
}

func localRequest[Request, Response any](ctx context.Context, c *LocalClient, operation string, call func(context.Context, Request) (Response, error), request Request) (Response, error) {
	return localCall(ctx, c, operation, "", func(ctx context.Context) (Response, error) { return call(ctx, request) })
}

// Normalize omitted args from legacy records the way JSON encoding does.
// A malformed payload must never reach a handler.
func normalizeArgs(job *kiq.Job) error {
	if job.Args == nil {
		job.Args = json.RawMessage("null")
	}
	if !json.Valid(job.Args) {
		return &client.Error{Status: http.StatusServiceUnavailable, Code: kiq.CodeUnavailable}
	}
	return nil
}

// Only Fetch may return a lease credential. The HTTP encoder omits this
// field automatically, but embedded callers receive ordinary Go values.
func jobResult(job kiq.Job, err error) (kiq.Job, error) {
	if err != nil {
		return kiq.Job{}, err
	}
	if err := normalizeArgs(&job); err != nil {
		return kiq.Job{}, err
	}
	if clientutil.ValidateJob(job) != nil {
		return kiq.Job{}, client.ErrProtocol
	}
	job.LeaseID = ""
	return job, nil
}

// Enqueue creates a job or returns the unfinished job holding its unique key.
func (c *LocalClient) Enqueue(ctx context.Context, request kiq.EnqueueRequest) (kiq.EnqueueResponse, error) {
	response, err := localRequest(ctx, c, "Enqueue", c.engine.Enqueue, request)
	response.Job, err = jobResult(response.Job, err)
	if err != nil {
		return kiq.EnqueueResponse{}, err
	}
	return response, nil
}

// EnqueueJSON marshals args and enqueues the job.
func (c *LocalClient) EnqueueJSON(ctx context.Context, queue, jobType string, args any, options kiq.EnqueueRequest) (kiq.EnqueueResponse, error) {
	request, err := clientutil.JSONRequest(queue, jobType, args, options)
	if err != nil {
		return kiq.EnqueueResponse{}, err
	}
	return c.Enqueue(ctx, request)
}

// Get returns a job by ID.
func (c *LocalClient) Get(ctx context.Context, id string) (kiq.Job, error) {
	return jobResult(localRequest(ctx, c, "Get", c.engine.Get, id))
}

// GetByUniqueKey returns the unfinished job holding a unique key.
func (c *LocalClient) GetByUniqueKey(ctx context.Context, key string) (kiq.Job, error) {
	return jobResult(localRequest(ctx, c, "GetByUniqueKey", c.engine.GetByUniqueKey, key))
}

// List returns a page of jobs in one state.
func (c *LocalClient) List(ctx context.Context, options client.ListOptions) (kiq.JobList, error) {
	list, err := localRequest(ctx, c, "List", c.engine.List, backend.ListQuery{
		State: options.State, Queue: options.Queue, Limit: max(0, options.Limit), Cursor: options.Cursor,
	})
	for i := range list.Jobs {
		list.Jobs[i], err = jobResult(list.Jobs[i], nil)
		if err != nil {
			return kiq.JobList{}, err
		}
	}
	return list, err
}

// Cancel cancels a job or asks the active worker to stop.
func (c *LocalClient) Cancel(ctx context.Context, id string) (kiq.Job, error) {
	return jobResult(localRequest(ctx, c, "Cancel", c.engine.Cancel, id))
}

// Retry makes a dead or cancelled job pending again.
func (c *LocalClient) Retry(ctx context.Context, id string) (kiq.Job, error) {
	return jobResult(localRequest(ctx, c, "Retry", c.engine.Retry, id))
}

// Delete removes a finished job.
func (c *LocalClient) Delete(ctx context.Context, id string) error {
	_, err := localCall(ctx, c, "Delete", "", func(ctx context.Context) (struct{}, error) { return struct{}{}, c.engine.Delete(ctx, id) })
	return err
}

// Fetch claims a job or returns nil when the poll ends without work.
func (c *LocalClient) Fetch(ctx context.Context, request kiq.FetchRequest) (*kiq.Lease, error) {
	sent := time.Now()
	// Bound backend I/O in addition to the requested long poll.
	wait := min(kiq.MaxWaitSeconds, max(0, request.WaitSeconds))
	ctx, cancel := context.WithTimeout(ctx, clientutil.RequestTimeout+time.Duration(wait)*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lease, err := c.engine.Fetch(ctx, c.workerID, request)
	if err != nil {
		if contextInterrupted(ctx, err) {
			return nil, ctx.Err()
		}
		if contextInterrupted(c.engine.fetchCtx, err) {
			return nil, context.Canceled
		}
		return nil, c.fault("Fetch", "", err)
	}
	if lease == nil {
		return nil, nil
	}
	if err := normalizeArgs(&lease.Job); err != nil {
		return nil, err
	}
	if clientutil.ValidateLease(lease) != nil {
		return nil, client.ErrProtocol
	}
	clientutil.BindLease(lease, sent, request)
	return lease, nil
}

func (c *LocalClient) ref(jobID, leaseID string) backend.LeaseRef {
	return backend.LeaseRef{JobID: jobID, LeaseID: leaseID, WorkerID: c.workerID}
}

// Heartbeat renews a lease and reports progress.
func (c *LocalClient) Heartbeat(ctx context.Context, jobID, leaseID string, request kiq.HeartbeatRequest) (kiq.HeartbeatResponse, error) {
	response, err := localCall(ctx, c, "Heartbeat", leaseID, func(ctx context.Context) (kiq.HeartbeatResponse, error) {
		return c.engine.Heartbeat(ctx, c.ref(jobID, leaseID), request)
	})
	if err == nil && response.Deadline.IsZero() {
		return kiq.HeartbeatResponse{}, client.ErrProtocol
	}
	return response, err
}

// Complete finishes a job successfully.
func (c *LocalClient) Complete(ctx context.Context, jobID, leaseID string) error {
	_, err := localCall(ctx, c, "Complete", leaseID, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, c.engine.Complete(ctx, c.ref(jobID, leaseID))
	})
	return err
}

// Fail reports a failed attempt.
func (c *LocalClient) Fail(ctx context.Context, jobID, leaseID string, request kiq.FailRequest) (kiq.State, error) {
	state, err := localCall(ctx, c, "Fail", leaseID, func(ctx context.Context) (kiq.State, error) {
		return c.engine.Fail(ctx, c.ref(jobID, leaseID), request)
	})
	if err == nil && state != kiq.StateRetrying && state != kiq.StateDead && state != kiq.StateCancelled {
		return "", client.ErrProtocol
	}
	return state, err
}

// Defer hands a job back before work has started.
func (c *LocalClient) Defer(ctx context.Context, jobID, leaseID string, request kiq.DeferRequest) (kiq.State, error) {
	state, err := localCall(ctx, c, "Defer", leaseID, func(ctx context.Context) (kiq.State, error) {
		return c.engine.Defer(ctx, c.ref(jobID, leaseID), request)
	})
	if err == nil && state != kiq.StateDeferred && state != kiq.StateDead && state != kiq.StateCancelled {
		return "", client.ErrProtocol
	}
	return state, err
}

// Queues summarizes every known queue.
func (c *LocalClient) Queues(ctx context.Context) ([]kiq.QueueStats, error) {
	return localCall(ctx, c, "Queues", "", c.engine.Queues)
}

// Queue summarizes one queue.
func (c *LocalClient) Queue(ctx context.Context, name string) (kiq.QueueStats, error) {
	return localRequest(ctx, c, "Queue", c.engine.Queue, name)
}

// PauseQueue stops new claims across all engines sharing the backend.
func (c *LocalClient) PauseQueue(ctx context.Context, name string) (kiq.QueueStats, error) {
	stats, err := localRequest(ctx, c, "PauseQueue", c.engine.PauseQueue, name)
	if err == nil {
		c.engine.log.Info("queue paused", "queue", name, "workerId", c.workerID)
	}
	return stats, err
}

// ResumeQueue allows new claims again.
func (c *LocalClient) ResumeQueue(ctx context.Context, name string) (kiq.QueueStats, error) {
	stats, err := localRequest(ctx, c, "ResumeQueue", c.engine.ResumeQueue, name)
	if err == nil {
		c.engine.log.Info("queue resumed", "queue", name, "workerId", c.workerID)
	}
	return stats, err
}

// Stats counts jobs and outcomes.
func (c *LocalClient) Stats(ctx context.Context) (kiq.Stats, error) {
	return localCall(ctx, c, "Stats", "", c.engine.Stats)
}

// Workers lists recently seen workers.
func (c *LocalClient) Workers(ctx context.Context) ([]kiq.WorkerInfo, error) {
	return localCall(ctx, c, "Workers", "", c.engine.Workers)
}

// RegisterSchedule creates or updates a named recurring job.
func (c *LocalClient) RegisterSchedule(ctx context.Context, req kiq.ScheduleRequest) (kiq.Schedule, error) {
	return localRequest(ctx, c, "RegisterSchedule", c.engine.RegisterSchedule, req)
}

// Schedules lists all registrations in name order.
func (c *LocalClient) Schedules(ctx context.Context) ([]kiq.Schedule, error) {
	return localCall(ctx, c, "Schedules", "", c.engine.Schedules)
}

// RunSchedule enqueues a manual run without moving the next automatic run.
func (c *LocalClient) RunSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return localRequest(ctx, c, "RunSchedule", c.engine.RunSchedule, name)
}

// PauseSchedule stops automatic enqueues.
func (c *LocalClient) PauseSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return localRequest(ctx, c, "PauseSchedule", c.engine.PauseSchedule, name)
}

// ResumeSchedule restarts automatic enqueues in the future.
func (c *LocalClient) ResumeSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return localRequest(ctx, c, "ResumeSchedule", c.engine.ResumeSchedule, name)
}

// RemoveSchedule forgets a registration without cancelling existing jobs.
func (c *LocalClient) RemoveSchedule(ctx context.Context, name string) error {
	_, err := localCall(ctx, c, "RemoveSchedule", "", func(ctx context.Context) (struct{}, error) {
		return struct{}{}, c.engine.RemoveSchedule(ctx, name)
	})
	return err
}
