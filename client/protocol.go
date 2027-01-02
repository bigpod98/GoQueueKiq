package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"

	"github.com/bigpod98/GoQueueKiq/internal/clientutil"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// ErrProtocol means a successful HTTP response did not satisfy the endpoint's
// contract. It cannot prove a renewal or settlement and is not temporary.
var ErrProtocol = errors.New("invalid kiqd response")

// Stats has already been decoded into a struct. Read its top-level keys in
// order because a map would silently discard repeated quarantine counts.
func validateStats(data []byte, stats *kiq.Stats) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if first, err := dec.Token(); err != nil || first != json.Delim('{') {
		return errors.New("expected JSON object")
	}
	required := map[string]bool{"states": false, "processed": false, "failed": false, "deferred": false}
	seenCount := false
	var raw json.RawMessage
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return err
		}
		name, ok := key.(string)
		if !ok {
			return errors.New("expected stats field name")
		}
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		isNull := bytes.Equal(raw, []byte("null"))
		if _, known := required[name]; known {
			required[name] = !isNull
		}
		// encoding/json also accepts differently cased struct fields.
		// Older servers may omit the count, but it must be unambiguous.
		if strings.EqualFold(name, "quarantined") {
			if seenCount || name != "quarantined" || isNull || stats.Quarantined < 0 {
				return errors.New("invalid or repeated quarantine count")
			}
			seenCount = true
		}
	}
	for name, present := range required {
		if !present {
			return fmt.Errorf("missing %s", name)
		}
	}
	return nil
}

// Check presence separately from decoded zero values: false is a valid boolean,
// while a missing or null boolean does not acknowledge anything. Unknown fields
// remain allowed for forward compatibility. Diagnostics never include payloads
// or lease credentials.
func validateResponse(data []byte, out any, status int, method, path string) error {
	if stats, ok := out.(*kiq.Stats); ok {
		return validateStats(data, stats)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if fields == nil {
		return errors.New("expected JSON object")
	}
	// Empty collections may be encoded as null by kiqd.
	requireCollection := func(name string) error {
		if _, ok := fields[name]; !ok {
			return fmt.Errorf("missing %s", name)
		}
		return nil
	}
	require := func(names ...string) error {
		for _, name := range names {
			raw, ok := fields[name]
			if !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return fmt.Errorf("missing %s", name)
			}
		}
		return nil
	}
	switch value := out.(type) {
	case *kiq.Lease:
		if err := require("job", "leaseId", "deadline", "heartbeatSeconds"); err != nil {
			return err
		}
		return clientutil.ValidateLease(value)
	case *kiq.HeartbeatResponse:
		if err := require("deadline", "cancel"); err != nil {
			return err
		}
		if _, ok := fields["stale"]; ok {
			if err := require("stale"); err != nil {
				return err
			}
		}
		if value.Deadline.IsZero() {
			return errors.New("invalid renewal deadline")
		}
	case *kiq.FailResponse:
		if value.State != kiq.StateRetrying && value.State != kiq.StateDead && value.State != kiq.StateCancelled {
			return errors.New("invalid failure outcome")
		}
	case *kiq.DeferResponse:
		if value.State != kiq.StateDeferred && value.State != kiq.StateDead && value.State != kiq.StateCancelled {
			return errors.New("invalid deferral outcome")
		}
	case *kiq.EnqueueResponse:
		if err := require("job", "created"); err != nil {
			return err
		}
		if value.Created != (status == http.StatusCreated) {
			return errors.New("created disagrees with HTTP status")
		}
		return clientutil.ValidateJob(value.Job)
	case *kiq.Job:
		if err := clientutil.ValidateJob(*value); err != nil {
			return err
		}
		if strings.HasPrefix(path, "/v1/jobs/") && path != "/v1/jobs/by-unique-key" {
			id, _, _ := strings.Cut(strings.TrimPrefix(path, "/v1/jobs/"), "/")
			expected, _ := url.PathUnescape(id)
			if value.ID != expected {
				return errors.New("job ID disagrees with request")
			}
		}
		if method == http.MethodPost && strings.HasSuffix(path, "/retry") && value.State != kiq.StatePending {
			return errors.New("invalid retry outcome")
		}
	case *kiq.JobList:
		if err := requireCollection("jobs"); err != nil {
			return err
		}
		for _, job := range value.Jobs {
			if err := clientutil.ValidateJob(job); err != nil {
				return err
			}
		}
	case *kiq.Schedule:
		if err := require("name", "queue", "type", "paused", "skipMissed", "allowOverlap"); err != nil {
			return err
		}
		if strings.HasSuffix(path, "/pause") && !value.Paused || strings.HasSuffix(path, "/resume") && value.Paused ||
			strings.HasSuffix(path, "/run") && value.LastJobID == "" {
			return errors.New("invalid schedule action outcome")
		}
		return validateSchedule(*value)
	case *kiq.SchedulesResponse:
		if err := requireCollection("schedules"); err != nil {
			return err
		}
		// Check presence on every entry, including false policy flags.
		var entries []json.RawMessage
		if err := json.Unmarshal(fields["schedules"], &entries); err != nil || len(entries) != len(value.Schedules) {
			return errors.New("invalid schedule list")
		}
		for i, raw := range entries {
			if err := validateResponse(raw, &value.Schedules[i], status, method, path); err != nil {
				return err
			}
		}
	case *kiq.QueueStats:
		if err := require("name", "pending", "latencySeconds", "paused"); err != nil {
			return err
		}
		if !kiq.ValidName(value.Name) {
			return errors.New("invalid queue name")
		}
		encoded := strings.TrimPrefix(path, "/v1/queues/")
		name, action, _ := strings.Cut(encoded, "/")
		expected, _ := url.PathUnescape(name)
		if value.Name != expected {
			return errors.New("queue name disagrees with request")
		}
		if method == http.MethodPost && (action == "pause" && !value.Paused || action == "resume" && value.Paused) {
			return errors.New("invalid queue pause outcome")
		}
	case *kiq.QueuesResponse:
		return requireCollection("queues")
	case *kiq.WorkersResponse:
		return requireCollection("workers")
	}
	return nil
}

func validateSchedule(s kiq.Schedule) error {
	if !kiq.ValidName(s.Name) || !kiq.ValidName(s.Queue) || !kiq.ValidName(s.Type) ||
		(s.LastJobID != "" && !clientutil.ValidJobID(s.LastJobID)) ||
		s.Paused != (s.NextRun == nil) || (s.LastRun == nil) != (s.LastJobID == "") ||
		!((s.Cron != "" && s.TimeZone != "" && s.IntervalSeconds == 0) ||
			(s.Cron == "" && s.TimeZone == "" && s.IntervalSeconds > 0 && s.IntervalSeconds <= math.MaxInt32)) {
		return errors.New("invalid schedule")
	}
	return nil
}
