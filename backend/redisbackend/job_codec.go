package redisbackend

import (
	"cmp"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func ms(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }

func msPointer(t *time.Time) string {
	if t == nil {
		return ""
	}
	return ms(*t)
}

func parseMS(value string) (time.Time, error) {
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMilli(parsed).UTC(), nil
}

func parseMSPointer(value string) (*time.Time, error) {
	if value == "" {
		return nil, nil
	}
	parsed, err := parseMS(value)
	return &parsed, err
}

// storedProgress and storedError hold times as milliseconds, so scripts can
// write them without formatting dates.
type storedProgress struct {
	Fraction    float64 `json:"fraction"`
	Message     string  `json:"message,omitempty"`
	UpdatedAtMS int64   `json:"updatedAtMs"`
}

type storedError struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	Attempt int    `json:"attempt"`
	AtMS    int64  `json:"atMs"`
}

type storedDeferral struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	AtMS    int64  `json:"atMs"`
}

func encodeProgress(progress *kiq.Progress) string {
	if progress == nil {
		return ""
	}
	data, _ := json.Marshal(storedProgress{progress.Fraction, progress.Message, progress.UpdatedAt.UnixMilli()})
	return string(data)
}

func encodeError(failure kiq.JobError) string {
	data, _ := json.Marshal(storedError{failure.Code, failure.Message, failure.Attempt, failure.At.UnixMilli()})
	return string(data)
}

func encodeDeferral(deferral *kiq.Deferral) string {
	if deferral == nil {
		return ""
	}
	data, _ := json.Marshal(storedDeferral{deferral.Code, deferral.Message, deferral.At.UnixMilli()})
	return string(data)
}

func encodeJob(job kiq.Job) []any {
	requires := ""
	if len(job.Requires) > 0 {
		data, _ := json.Marshal(job.Requires)
		requires = string(data)
	}
	cancelRequested := "0"
	if job.CancelRequested {
		cancelRequested = "1"
	}
	lastError := ""
	if job.LastError != nil {
		lastError = encodeError(*job.LastError)
	}
	fields := []any{
		"id", job.ID, "queue", job.Queue, "type", job.Type, "args", string(job.Args), "uniqueKey", job.UniqueKey,
		"requires", requires, "state", string(job.State), "attempt", job.Attempt, "maxAttempts", job.MaxAttempts,
		"deferrals", job.Deferrals, "maxDeferrals", job.MaxDeferrals, "lastDeferral", encodeDeferral(job.LastDeferral),
		"timeoutSeconds", job.TimeoutSeconds, "createdAt", ms(job.CreatedAt), "runAt", ms(job.RunAt),
		"startedAt", msPointer(job.StartedAt), "finishedAt", msPointer(job.FinishedAt),
		"cancelRequested", cancelRequested, "progress", encodeProgress(job.Progress), "lastError", lastError,
		"workerId", job.WorkerID, "instance", job.Instance, "leaseId", job.LeaseID,
		"leaseDeadline", msPointer(job.LeaseDeadline),
	}
	// Up to 64 bytes per job fits the 64 KiB Lua scan budget for a
	// default batch of 1000 promotions. Use native hashing above that.
	if len(job.Args) > 64 && json.Valid(job.Args) {
		fields = append(fields, "argsSHA1", fmt.Sprintf("%x", sha1.Sum(job.Args)))
	}
	return fields
}

// A continuation can also be needed when args fit the enqueue threshold
// but together with metadata exceed the Lua validation budget.
// Redis checks the digest again inside the transition before using the verdict.
func checkLargeArgs(payload string) (string, bool) {
	if payload == "" {
		return "", false
	}
	raw := []byte(payload)
	return fmt.Sprintf("%x", sha1.Sum(raw)), json.Valid(raw)
}

// decodeJob decodes a job hash. It returns ErrNotFound for an empty hash.
func decodeJob(fields map[string]string) (kiq.Job, error) {
	if len(fields) == 0 || fields["id"] == "" {
		return kiq.Job{}, backend.ErrNotFound
	}
	job := kiq.Job{
		ID: fields["id"], Queue: fields["queue"], Type: fields["type"], UniqueKey: fields["uniqueKey"],
		State: kiq.State(fields["state"]), CancelRequested: fields["cancelRequested"] == "1",
		WorkerID: fields["workerId"], Instance: fields["instance"], LeaseID: fields["leaseId"],
	}
	if fields["args"] != "" {
		job.Args = json.RawMessage(fields["args"])
	}
	// Decode failures reach kiqd logs. Report only fixed field names, since
	// both the stored ID and the parser's input can contain private data.
	var decodeErr error
	check := func(name string, err error) {
		if err != nil && decodeErr == nil {
			decodeErr = fmt.Errorf("decode job: invalid %s", name)
		}
	}
	number := func(name string) int {
		value, err := strconv.Atoi(cmp.Or(fields[name], "0"))
		check(name, err)
		return value
	}
	job.Attempt, job.MaxAttempts, job.TimeoutSeconds = number("attempt"), number("maxAttempts"), number("timeoutSeconds")
	job.Deferrals, job.MaxDeferrals = number("deferrals"), number("maxDeferrals")
	var err error
	job.CreatedAt, err = parseMS(fields["createdAt"])
	check("createdAt", err)
	job.RunAt, err = parseMS(fields["runAt"])
	check("runAt", err)
	job.StartedAt, err = parseMSPointer(fields["startedAt"])
	check("startedAt", err)
	job.FinishedAt, err = parseMSPointer(fields["finishedAt"])
	check("finishedAt", err)
	job.LeaseDeadline, err = parseMSPointer(fields["leaseDeadline"])
	check("leaseDeadline", err)
	if value := fields["requires"]; value != "" {
		check("requires", json.Unmarshal([]byte(value), &job.Requires))
	}
	if value := fields["progress"]; value != "" {
		var stored storedProgress
		check("progress", json.Unmarshal([]byte(value), &stored))
		job.Progress = &kiq.Progress{Fraction: stored.Fraction, Message: stored.Message, UpdatedAt: time.UnixMilli(stored.UpdatedAtMS).UTC()}
	}
	if value := fields["lastError"]; value != "" {
		var stored storedError
		check("lastError", json.Unmarshal([]byte(value), &stored))
		job.LastError = &kiq.JobError{Code: stored.Code, Message: stored.Message, Attempt: stored.Attempt, At: time.UnixMilli(stored.AtMS).UTC()}
	}
	if value := fields["lastDeferral"]; value != "" {
		var stored storedDeferral
		check("lastDeferral", json.Unmarshal([]byte(value), &stored))
		job.LastDeferral = &kiq.Deferral{Code: stored.Code, Message: stored.Message, At: time.UnixMilli(stored.AtMS).UTC()}
	}
	if decodeErr != nil {
		return kiq.Job{}, decodeErr
	}
	return job, nil
}

// decodeReply decodes an HGETALL reply returned by a script.
func decodeReply(reply any) (kiq.Job, error) {
	values, ok := reply.([]any)
	if !ok || len(values)%2 != 0 {
		return kiq.Job{}, fmt.Errorf("unexpected script reply %T", reply)
	}
	fields := make(map[string]string, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		key, _ := values[i].(string)
		value, _ := values[i+1].(string)
		fields[key] = value
	}
	return decodeJob(fields)
}
