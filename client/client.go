// Package client calls the kiqd HTTP API (api/http.md) for producers,
// workers, and operators. The worker package builds a job runtime on it.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Error is a non-success API response.
type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("kiqd: %d %s: %s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("kiqd: %d %s", e.Status, e.Code)
}

// ErrResponseTooLarge means a successful response was longer than
// Options.MaxResponseBytes, so it was not decoded.
var ErrResponseTooLarge = errors.New("kiqd response too large")

// DefaultMaxResponseBytes is the default Options.MaxResponseBytes. It holds
// a full list page (16 MiB of jobs by default) and a single job with the
// default 1 MiB args limit; raise it when kiqd's --args-limit is raised far
// beyond that.
const DefaultMaxResponseBytes = 64 << 20

// IsCode reports whether err is an API Error with the code.
func IsCode(err error, code string) bool {
	var apiError *Error
	return errors.As(err, &apiError) && apiError.Code == code
}

// IsLeaseLost reports whether the lease is gone and its work must stop.
func IsLeaseLost(err error) bool {
	return IsCode(err, kiq.CodeLeaseLost) || IsCode(err, kiq.CodeNotFound)
}

// Temporary reports whether err is a transport/body-read failure, a deadline,
// or an HTTP 408, 429, or 5xx response. Cancellation, successful responses that
// cannot be decoded or exceed MaxResponseBytes, other HTTP statuses, and local
// request/configuration errors are permanent. Wrapping preserves classification.
// A temporary error does not guarantee that repeating a mutation is safe.
func Temporary(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var local *localRequestError
	if errors.As(err, &local) {
		return false
	}
	var apiError *Error
	if errors.As(err, &apiError) {
		return apiError.Status == http.StatusRequestTimeout || apiError.Status == http.StatusTooManyRequests ||
			(apiError.Status >= 500 && apiError.Status <= 599)
	}
	var transport *transportError
	return errors.As(err, &transport) || errors.Is(err, context.DeadlineExceeded)
}

// transportError marks failures sending a request or reading its response,
// separately from local request errors and invalid successful responses.
type transportError struct{ error }

func (e *transportError) Unwrap() error { return e.error }

// localRequestError preserves the cause of a failure building a request while
// marking it permanent, including errors returned by an argument marshaler.
type localRequestError struct{ error }

func (e *localRequestError) Unwrap() error { return e.error }

// Options configures a client.
type Options struct {
	// AllowHTTP permits a plain-HTTP URL for local development.
	AllowHTTP bool
	// HTTPClient defaults to one that refuses all redirects and has no total
	// timeout; requests are bounded by RequestTimeout plus any long-poll wait.
	// A supplied client is used unchanged. Its caller must configure a safe
	// CheckRedirect policy: Authorization headers and lease IDs in URL paths
	// are credentials, even across redirects that drop Authorization.
	HTTPClient *http.Client
	// RequestTimeout bounds each request; zero uses 30 seconds.
	RequestTimeout time.Duration
	// MaxResponseBytes bounds a response body; zero uses
	// DefaultMaxResponseBytes. Longer successful responses fail with
	// ErrResponseTooLarge.
	MaxResponseBytes int64
}

// Client calls kiqd with a bearer token.
type Client struct {
	base    *url.URL
	token   string
	http    *http.Client
	timeout time.Duration
	limit   int64
}

// New creates a client. The URL must use https unless AllowHTTP is set.
// The bearer token must be at least 32 bytes, without ASCII spaces or controls.
func New(baseURL, token string, options Options) (*Client, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" ||
		(parsed.Scheme != "https" && !(parsed.Scheme == "http" && options.AllowHTTP)) {
		return nil, errors.New("kiqd URL must be an https URL without credentials, query, or fragment")
	}
	if len(token) < 32 {
		return nil, errors.New("kiqd token must be at least 32 bytes")
	}
	for i := range len(token) {
		if token[i] <= ' ' || token[i] == 0x7f {
			return nil, errors.New("kiqd token must not contain ASCII spaces or control bytes")
		}
	}
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}}
	}
	timeout := options.RequestTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	limit := options.MaxResponseBytes
	if limit <= 0 {
		limit = DefaultMaxResponseBytes
	}
	parsed.Path = strings.TrimSuffix(parsed.Path, "/")
	return &Client{base: parsed, token: token, http: httpClient, timeout: timeout, limit: limit}, nil
}

// requestError preserves transport error classification while removing lease
// credentials from both the operation path and nested error text.
type requestError struct {
	message string
	cause   error
}

func (e *requestError) Error() string { return e.message }
func (e *requestError) Unwrap() error { return e.cause }

func safeRequestError(method, path string, err error) error {
	redact := func(text string) string { return text }
	if _, tail, ok := strings.Cut(path, "/leases/"); ok {
		lease, _, _ := strings.Cut(tail, "/")
		if lease != "" {
			decoded, _ := url.PathUnescape(lease)
			redact = func(text string) string {
				text = strings.ReplaceAll(text, lease, "[redacted]")
				if decoded != "" {
					text = strings.ReplaceAll(text, decoded, "[redacted]")
				}
				return text
			}
		}
	}
	// Clone URL wrappers too, so errors.As callers get safe URL/error text.
	var sanitize func(error) error
	sanitize = func(cause error) error {
		if u, ok := cause.(*url.Error); ok {
			return &url.Error{Op: redact(u.Op), URL: redact(u.URL), Err: sanitize(u.Err)}
		}
		return cause
	}
	return &requestError{message: redact(fmt.Sprintf("kiqd %s %s: %s", method, path, err)), cause: sanitize(err)}
}

// do sends a request; wait extends the timeout for long polls. It returns
// the status code. Each endpoint declares its allowed success statuses.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any, wait time.Duration, statuses ...int) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout+wait)
	defer cancel()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, &localRequestError{err}
		}
		reader = bytes.NewReader(encoded)
	}
	target := c.base.String() + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, &localRequestError{safeRequestError(method, path, err)}
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.http.Do(request)
	if err != nil {
		return 0, &transportError{safeRequestError(method, path, err)}
	}
	defer response.Body.Close()
	status := response.StatusCode
	// Read one byte past the limit to tell a truncated body from one that
	// ends exactly at it.
	data, err := io.ReadAll(io.LimitReader(response.Body, c.limit+1))
	if status < 200 || status >= 300 {
		// The HTTP status determines retry behavior even if its diagnostic
		// body is malformed, oversized, or interrupted while being read.
		var failure kiq.ErrorResponse
		_ = json.Unmarshal(data, &failure)
		return status, &Error{Status: status, Code: failure.Error, Message: failure.Message}
	}
	if err != nil {
		return 0, &transportError{safeRequestError(method, path, err)}
	}
	if len(statuses) == 0 {
		statuses = []int{http.StatusOK}
	}
	if !slices.Contains(statuses, status) {
		return status, fmt.Errorf("%w: unexpected HTTP status %d", ErrProtocol, status)
	}
	if status == http.StatusNoContent {
		if len(data) != 0 {
			return status, fmt.Errorf("%w: expected empty response", ErrProtocol)
		}
		return status, nil
	}
	if int64(len(data)) > c.limit {
		return status, safeRequestError(method, path, fmt.Errorf("response exceeds %d bytes (raise client.Options.MaxResponseBytes): %w",
			c.limit, ErrResponseTooLarge))
	}
	if err := json.Unmarshal(data, out); err != nil {
		return status, fmt.Errorf("%w: %w", ErrProtocol, err)
	}
	if err := validateResponse(data, out, status, method, path); err != nil {
		return status, fmt.Errorf("%w: %s", ErrProtocol, err)
	}
	return status, nil
}

func jobPath(id string) string { return "/v1/jobs/" + url.PathEscape(id) }

func leasePath(jobID, leaseID string) string {
	return jobPath(jobID) + "/leases/" + url.PathEscape(leaseID)
}

// Enqueue creates a job, or returns the unfinished job holding its unique
// key with Created false.
func (c *Client) Enqueue(ctx context.Context, request kiq.EnqueueRequest) (kiq.EnqueueResponse, error) {
	var response kiq.EnqueueResponse
	// json.Marshal would silently change an invalid key before transmission.
	if !utf8.ValidString(request.UniqueKey) {
		return response, &localRequestError{errors.New("uniqueKey must be valid UTF-8")}
	}
	_, err := c.do(ctx, http.MethodPost, "/v1/jobs", nil, request, &response, 0, http.StatusOK, http.StatusCreated)
	return response, err
}

// EnqueueJSON marshals args and enqueues the job.
func (c *Client) EnqueueJSON(ctx context.Context, queue, jobType string, args any, options kiq.EnqueueRequest) (kiq.EnqueueResponse, error) {
	encoded, err := json.Marshal(args)
	if err != nil {
		return kiq.EnqueueResponse{}, &localRequestError{err}
	}
	options.Queue, options.Type, options.Args = queue, jobType, encoded
	return c.Enqueue(ctx, options)
}

// Get returns a job.
func (c *Client) Get(ctx context.Context, id string) (kiq.Job, error) {
	var job kiq.Job
	_, err := c.do(ctx, http.MethodGet, jobPath(id), nil, nil, &job, 0)
	return job, err
}

// GetByUniqueKey returns the unfinished job holding a unique key.
func (c *Client) GetByUniqueKey(ctx context.Context, key string) (kiq.Job, error) {
	var job kiq.Job
	_, err := c.do(ctx, http.MethodGet, "/v1/jobs/by-unique-key", url.Values{"key": {key}}, nil, &job, 0)
	return job, err
}

// ListOptions selects a page of jobs.
type ListOptions struct {
	State  kiq.State
	Queue  string
	Limit  int
	Cursor string
}

// List returns a page of jobs in one state. A page may hold fewer than
// Limit jobs while NextCursor is set; page until NextCursor is empty.
func (c *Client) List(ctx context.Context, options ListOptions) (kiq.JobList, error) {
	query := url.Values{"state": {string(options.State)}}
	if options.Queue != "" {
		query.Set("queue", options.Queue)
	}
	if options.Limit > 0 {
		query.Set("limit", strconv.Itoa(options.Limit))
	}
	if options.Cursor != "" {
		query.Set("cursor", options.Cursor)
	}
	var list kiq.JobList
	_, err := c.do(ctx, http.MethodGet, "/v1/jobs", query, nil, &list, 0)
	return list, err
}

// Cancel cancels a job, or asks its worker to stop if it is running.
func (c *Client) Cancel(ctx context.Context, id string) (kiq.Job, error) {
	var job kiq.Job
	_, err := c.do(ctx, http.MethodPost, jobPath(id)+"/cancel", nil, struct{}{}, &job, 0)
	return job, err
}

// Retry makes a dead or cancelled job pending again.
func (c *Client) Retry(ctx context.Context, id string) (kiq.Job, error) {
	var job kiq.Job
	_, err := c.do(ctx, http.MethodPost, jobPath(id)+"/retry", nil, struct{}{}, &job, 0)
	return job, err
}

// Delete removes a finished job.
func (c *Client) Delete(ctx context.Context, id string) error {
	_, err := c.do(ctx, http.MethodDelete, jobPath(id), nil, nil, nil, 0, http.StatusNoContent)
	return err
}

// Fetch claims a job, long-polling for up to request.WaitSeconds. It
// returns nil when none became ready.
func (c *Client) Fetch(ctx context.Context, request kiq.FetchRequest) (*kiq.Lease, error) {
	var lease kiq.Lease
	sent := time.Now()
	status, err := c.do(ctx, http.MethodPost, "/v1/fetch", nil, request, &lease, time.Duration(request.WaitSeconds)*time.Second, http.StatusOK, http.StatusNoContent)
	if err != nil || status == http.StatusNoContent {
		return nil, err
	}
	duration := request.LeaseSeconds
	if duration == 0 {
		duration = kiq.DefaultLeaseSeconds
	}
	lease.LocalDeadline = sent.Add(time.Duration(duration)*time.Second - time.Millisecond)
	lease.Job.LeaseID = lease.LeaseID
	return &lease, nil
}

// Heartbeat requests a renewal and reports progress. A stale response
// carries the current cancellation flag but does not confirm a renewal.
func (c *Client) Heartbeat(ctx context.Context, jobID, leaseID string, request kiq.HeartbeatRequest) (kiq.HeartbeatResponse, error) {
	var response kiq.HeartbeatResponse
	_, err := c.do(ctx, http.MethodPost, leasePath(jobID, leaseID)+"/heartbeat", nil, request, &response, 0)
	return response, err
}

// Complete finishes a job. It is safe to repeat after a lost response.
// CodeCancellationRequested means the matching lease was live but cancellation
// won; after stopping work, report Fail to settle it. A subsequent report still
// needs a live lease. IsLeaseLost instead means discard the result.
func (c *Client) Complete(ctx context.Context, jobID, leaseID string) error {
	_, err := c.do(ctx, http.MethodPost, leasePath(jobID, leaseID)+"/complete", nil, struct{}{}, nil, 0, http.StatusNoContent)
	return err
}

// Fail reports a failed attempt and returns the job's new state. It is
// safe to repeat after a lost response.
func (c *Client) Fail(ctx context.Context, jobID, leaseID string, request kiq.FailRequest) (kiq.State, error) {
	var response kiq.FailResponse
	_, err := c.do(ctx, http.MethodPost, leasePath(jobID, leaseID)+"/fail", nil, request, &response, 0)
	if err != nil {
		return "", err
	}
	return response.State, nil
}

// Defer hands a job back without consuming its attempt and returns the job's
// new state. It is safe to repeat after a lost response.
func (c *Client) Defer(ctx context.Context, jobID, leaseID string, request kiq.DeferRequest) (kiq.State, error) {
	var response kiq.DeferResponse
	_, err := c.do(ctx, http.MethodPost, leasePath(jobID, leaseID)+"/defer", nil, request, &response, 0)
	if err != nil {
		return "", err
	}
	return response.State, nil
}

// Queues summarizes every queue.
func (c *Client) Queues(ctx context.Context) ([]kiq.QueueStats, error) {
	var response kiq.QueuesResponse
	_, err := c.do(ctx, http.MethodGet, "/v1/queues", nil, nil, &response, 0)
	return response.Queues, err
}

func queuePath(name string) string { return "/v1/queues/" + url.PathEscape(name) }

// Queue summarizes one queue, including whether it is paused.
func (c *Client) Queue(ctx context.Context, name string) (kiq.QueueStats, error) {
	var stats kiq.QueueStats
	_, err := c.do(ctx, http.MethodGet, queuePath(name), nil, nil, &stats, 0)
	return stats, err
}

// PauseQueue stops kiqd from leasing the queue's jobs, through every
// replica, until ResumeQueue. Running jobs continue and report as usual.
// It is safe to repeat and returns the queue's summary.
func (c *Client) PauseQueue(ctx context.Context, name string) (kiq.QueueStats, error) {
	var stats kiq.QueueStats
	_, err := c.do(ctx, http.MethodPost, queuePath(name)+"/pause", nil, struct{}{}, &stats, 0)
	return stats, err
}

// ResumeQueue lets kiqd lease the queue's jobs again. It is safe to repeat
// and returns the queue's summary.
func (c *Client) ResumeQueue(ctx context.Context, name string) (kiq.QueueStats, error) {
	var stats kiq.QueueStats
	_, err := c.do(ctx, http.MethodPost, queuePath(name)+"/resume", nil, struct{}{}, &stats, 0)
	return stats, err
}

// Stats counts jobs.
func (c *Client) Stats(ctx context.Context) (kiq.Stats, error) {
	var stats kiq.Stats
	_, err := c.do(ctx, http.MethodGet, "/v1/stats", nil, nil, &stats, 0)
	return stats, err
}

// Workers lists recently seen workers.
func (c *Client) Workers(ctx context.Context) ([]kiq.WorkerInfo, error) {
	var response kiq.WorkersResponse
	_, err := c.do(ctx, http.MethodGet, "/v1/workers", nil, nil, &response, 0)
	return response.Workers, err
}
