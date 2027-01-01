// Package clientutil shares request building and lease checks between
// the HTTP and embedded clients.
package clientutil

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// RequestTimeout is the default budget before extending it for long polls.
const RequestTimeout = 30 * time.Second

// IsNil also recognizes typed nil pointers stored in interfaces.
func IsNil(value any) bool {
	v := reflect.ValueOf(value)
	return !v.IsValid() || (v.Kind() == reflect.Pointer && v.IsNil())
}

// RequestError preserves the cause of a failure building a request while
// marking it permanent, including errors returned by an argument marshaler.
type RequestError struct{ Err error }

func (e *RequestError) Error() string { return e.Err.Error() }
func (e *RequestError) Unwrap() error { return e.Err }

func JSONRequest(queue, jobType string, args any, options kiq.EnqueueRequest) (kiq.EnqueueRequest, error) {
	encoded, err := json.Marshal(args)
	if err != nil {
		return kiq.EnqueueRequest{}, &RequestError{Err: err}
	}
	options.Queue, options.Type, options.Args = queue, jobType, encoded
	return options, nil
}

func validID(id string, size int) bool {
	if len(id) != size {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// ValidJobID reports whether id contains 32 hexadecimal digits.
func ValidJobID(id string) bool { return validID(id, 32) }

func ValidateJob(job kiq.Job) error {
	if !ValidJobID(job.ID) || !kiq.ValidName(job.Queue) || !kiq.ValidName(job.Type) || !job.State.Valid() {
		return errors.New("missing or invalid job identity or state")
	}
	return nil
}

func ValidateLease(value *kiq.Lease) error {
	if err := ValidateJob(value.Job); err != nil {
		return err
	}
	if value.Job.State != kiq.StateActive || !validID(value.LeaseID, 64) || value.Deadline.IsZero() || value.HeartbeatSeconds <= 0 || value.HeartbeatSeconds > kiq.MaxLeaseSeconds/4 {
		return errors.New("invalid lease fields")
	}
	return nil
}

// BindLease includes long-poll and transport latency in the local budget.
// The engine truncates to milliseconds, so reserve one millisecond.
func BindLease(lease *kiq.Lease, sent time.Time, request kiq.FetchRequest) {
	duration := request.LeaseSeconds
	if duration == 0 {
		duration = kiq.DefaultLeaseSeconds
	}
	lease.LocalDeadline = sent.Add(time.Duration(duration)*time.Second - time.Millisecond)
	lease.Job.LeaseID = lease.LeaseID
}
