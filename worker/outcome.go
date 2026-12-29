package worker

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Causes of a handler's context cancellation, available through
// context.Cause.
var (
	// ErrCancelled means the job was cancelled; the handler should stop.
	ErrCancelled = errors.New("job cancelled")
	// ErrLeaseLost means another attempt may run the job; the handler
	// must stop without publishing results.
	ErrLeaseLost = errors.New("lease lost")
	// ErrTimeout means the job exceeded its timeoutSeconds.
	ErrTimeout = errors.New("job timed out")
	// ErrShutdown means the worker is stopping; the claimed attempt is consumed.
	// The job retries immediately if its attempt budget permits.
	ErrShutdown = errors.New("worker shutting down")
)

// Error controls how a failure is reported. Handlers return other errors
// as retryable failures with code "error".
type Error struct {
	// Code matches ^[a-z0-9_]{1,64}$.
	Code      string
	Retryable bool
	// RetryAfter overrides the server's backoff when positive, rounded to
	// whole seconds and clamped to 1–604800 seconds.
	RetryAfter time.Duration
	// Deferred hands the job back without consuming its attempt; see Defer.
	Deferred bool
	Err      error
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Err == nil {
		return e.Code
	}
	return e.Code + ": " + e.Err.Error()
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func errorMessage(err error) string {
	if err == nil {
		return ""
	}
	return truncate(err.Error())
}

func errorCode(code string) string {
	if !kiq.ValidCode(code) {
		return "error"
	}
	return code
}

// Permanent fails the job without retrying.
func Permanent(code string, err error) error { return &Error{Code: code, Err: err} }

// Retry fails the attempt and retries with the server's backoff.
func Retry(code string, err error) error { return &Error{Code: code, Retryable: true, Err: err} }

// RetryAfter fails the attempt and retries after delay, rounded to whole
// seconds and clamped to 1–604800 seconds. A zero or negative delay uses the
// server's backoff.
func RetryAfter(code string, delay time.Duration, err error) error {
	return &Error{Code: code, Retryable: true, RetryAfter: delay, Err: err}
}

// Defer hands the job back because the handler could not start it yet, for
// example because the application still reports a running attempt or its
// API is unavailable. The attempt is not consumed; the job runs again after
// delay (zero uses the server default), as long as it has deferrals left.
// Positive delays round to whole seconds, clamped to at least one second
// and at most the server's maximum. Negative delays use the server default.
// Use it only before the handler has started any effect of its own; once
// work has begun, return Retry or Permanent instead.
func Defer(code string, delay time.Duration, err error) error {
	return &Error{Code: code, Deferred: true, RetryAfter: delay, Err: err}
}

// deferral converts a handler's result into a deferral, or reports false.
func deferral(err error) (kiq.DeferRequest, bool) {
	var handlerError *Error
	if !errors.As(err, &handlerError) || handlerError == nil || !handlerError.Deferred {
		return kiq.DeferRequest{}, false
	}
	return kiq.DeferRequest{Code: errorCode(handlerError.Code), Message: errorMessage(handlerError.Err), DeferInSeconds: seconds(handlerError.RetryAfter)}, true
}

// seconds rounds positive delays to at least one second within the server's limit.
func seconds(delay time.Duration) int {
	if delay <= 0 {
		return 0
	}
	return max(1, int(min(delay, kiq.MaxTimeoutSeconds*time.Second).Round(time.Second)/time.Second))
}

func truncate(message string) string {
	// Match encoding/json for handler text containing invalid UTF-8 bytes.
	if utf8.ValidString(message) && utf8.RuneCountInString(message) <= 1000 {
		return message
	}
	runes := []rune(message)
	if len(runes) <= 1000 {
		return string(runes)
	}
	return string(runes[:999]) + "…"
}

// failure converts a handler's result into a report. Messages are visible
// to anyone who can read the job, so handlers should not put secrets in
// error text.
func failure(ctx context.Context, err error) kiq.FailRequest {
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, ErrCancelled):
		return kiq.FailRequest{Code: kiq.FailureCancelled, Message: "cancelled"}
	case errors.Is(cause, ErrShutdown):
		zero := 0
		return kiq.FailRequest{Code: "worker_stopped", Message: "worker stopped", Retryable: true, RetryInSeconds: &zero}
	case errors.Is(cause, ErrTimeout):
		return kiq.FailRequest{Code: "timeout", Message: "timed out", Retryable: true}
	}
	var handlerError *Error
	if errors.As(err, &handlerError) && handlerError != nil {
		report := kiq.FailRequest{Code: errorCode(handlerError.Code), Message: errorMessage(handlerError.Err), Retryable: handlerError.Retryable}
		if handlerError.RetryAfter > 0 {
			delay := seconds(handlerError.RetryAfter)
			report.RetryInSeconds = &delay
		}
		return report
	}
	return kiq.FailRequest{Code: "error", Message: errorMessage(err), Retryable: true}
}
