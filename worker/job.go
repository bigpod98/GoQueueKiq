package worker

import (
	"context"
	"encoding/json"
	"math"
	"sync"
	"time"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Job is a running job.
type Job struct {
	kiq.Job
	mu       sync.Mutex
	progress *float64
	message  string
	changed  chan struct{}
}

// Decode unmarshals the job's args.
func (j *Job) Decode(into any) error { return json.Unmarshal(j.Args, into) }

// Progress records progress between 0 and 1. It is sent with a heartbeat
// promptly, but at most every progressInterval.
func (j *Job) Progress(fraction float64, message string) {
	if math.IsNaN(fraction) {
		return
	}
	fraction = min(1, max(0, fraction))
	j.mu.Lock()
	j.progress = &fraction
	j.message = truncate(message)
	j.mu.Unlock()
	select {
	case j.changed <- struct{}{}:
	default:
	}
}

// progressInterval rate-limits heartbeats sent for progress updates.
const progressInterval = 5 * time.Second

func (j *Job) heartbeatRequest(leaseSeconds int) kiq.HeartbeatRequest {
	j.mu.Lock()
	defer j.mu.Unlock()
	return kiq.HeartbeatRequest{Progress: j.progress, Message: j.message, LeaseSeconds: leaseSeconds}
}

type jobKey struct{}

// FromContext returns the running job of a handler's context.
func FromContext(ctx context.Context) (*Job, bool) {
	job, ok := ctx.Value(jobKey{}).(*Job)
	return job, ok
}
