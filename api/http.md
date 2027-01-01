# HTTP API v1

kiqd serves this API; [`server/http.go`](../server/http.go) implements it and
[`client`](../client) calls it. See [the design](../docs/design.md) for the
semantics behind it.

## Conventions

- Every matched `/v1` and `/metrics` route requires `Authorization: Bearer <token>`.
  The Bearer scheme is case-insensitive; token bytes are exact and case-sensitive.
  Use one space between scheme and token; whitespace in tokens is rejected.
  Missing or unknown tokens return 401 `unauthorized` with
  `WWW-Authenticate: Bearer`; a token without the needed role returns 403
  `forbidden`.
- Bodies are UTF-8 JSON with camelCase fields. Malformed UTF-8, unknown fields
  and trailing data return 400 `invalid_request`. Exactly one JSON value is required;
  trailing whitespace is allowed. Request-body read failures return 400
  `invalid_request`; exceeding the body size limit returns 413 `invalid_request`.
- Errors from matched handlers are `{ "error": "code", "message": "optional detail" }`.
  Clients branch on `error`, not `message`. Unknown paths return plain-text
  404; an unsupported method on a known path returns plain-text 405 with
  `Allow`. These router responses precede authentication and have no JSON
  code, so clients must also handle errors by HTTP status. Path-cleaning
  redirects and HEAD handling follow Go's `http.ServeMux`.
- Times are RFC 3339 in UTC with millisecond precision.
- All kiqd replicas sharing storage must have synchronized wall clocks,
  including maintenance replicas. Worker wall clocks need not match kiqd.
  There is no server-enforced skew tolerance; see [Replica clocks](../docs/design.md#replica-clocks)
  for timing risks and operational requirements.
- Use TLS (`--tls-cert`/`--tls-key`, or a terminating ingress) for any caller
  outside a trusted network.
- Configure the final kiqd URL directly. The default Go client refuses all
  redirects (even with `AllowHTTP`) and returns the 3xx as a non-temporary
  `client.Error`, without contacting the destination. A supplied
  `client.Options.HTTPClient` is used unchanged; its caller must configure a
  safe `CheckRedirect` policy for bearer headers, lease IDs in URL paths,
  and request bodies. Refuse redirects with `http.ErrUseLastResponse` unless
  every destination is explicitly trusted to receive those credentials.

| Code | Status | Meaning |
| ---- | ------ | ------- |
| `invalid_request` | 400 | Validation failed; `message` says why |
| `invalid_request` | 413 | Request body exceeds the configured limit |
| `unauthorized` | 401 | Missing or unknown token |
| `forbidden` | 403 | Role or queue not allowed |
| `not_found` | 404 | No such schedule or job, or a job on a queue this token may not see |
| `lease_lost` | 409 | The lease is no longer live or the report conflicts with an earlier outcome |
| `cancellation_requested` | 409 | Completion was rejected under a live matching lease because cancellation won; stop work and report failure to settle cancellation |
| `not_terminal` | 409 | Only finished jobs can be deleted |
| `not_retryable` | 409 | Only dead or cancelled jobs can be retried |
| `unique_conflict` | 409 | Another unfinished job holds the unique key |
| `schedule_busy` | 409 | The last job is unfinished and the schedule disallows overlap |
| `schedule_changed` | 409 | A schedule action encountered a newer version. Inspect current state before repeating it |
| `unavailable` | 503 | Backend, context, or response encoding failure, including an interrupted fetch during shutdown |

The Go client's `Temporary` classifies transport/body-read failures, request
deadlines, HTTP 408, HTTP 429, and HTTP 500–599 as transient. Cancellation,
local request errors, successful responses that violate the endpoint contract or exceed
`client.Options.MaxResponseBytes`, and other HTTP errors (including 404 and
returned 3xx) are permanent. An HTTP error's status governs classification
even when its body cannot be read or decoded. The worker retries transient
fetch failures with bounded backoff while its context is live; a permanent
fetch failure stops fetching, drains running jobs, then returns the error.
See [worker shutdown](../docs/design.md#worker-shutdown) for cleanup semantics.

The Go client requires each endpoint's documented success status: enqueue
uses 201 with `created: true` or 200 with explicit `created: false`; fetch
uses 200 with a complete lease or 204 for no job; delete and complete use
204; other endpoints use 200. JSON successes must be objects with required
fields. Fetch requires a valid active job, job/lease IDs, a nonzero deadline,
and a positive heartbeat interval. Heartbeat requires a nonzero deadline and
an explicit boolean `cancel` (false is valid). Optional `stale` must be
a boolean when present. Fail accepts only `retrying`,
`dead`, or `cancelled`; defer accepts only `deferred`, `dead`, or `cancelled`.
Missing/null required fields and unexpected successful statuses return permanent
`client.ErrProtocol` errors and cannot renew validity or acknowledge settlement.
Empty collection fields may be null. Unknown response fields remain allowed
for forward compatibility.

## Credentials

kiqd reads the file named by `--credentials` (`KIQ_CREDENTIALS`) at startup.
The file must contain exactly one JSON document; trailing whitespace is accepted,
but additional JSON values or garbage fail startup.
It holds token hashes, never tokens; `kiq token` generates a token and its
hash. Restart kiqd to apply changes.

```json
{"credentials": [
  {"id": "media-api", "tokenSha256": "64 hex digits", "roles": ["producer"], "queues": ["media.*"]},
  {"id": "render-win-01", "tokenSha256": "64 hex digits", "roles": ["worker"], "queues": ["media.*"]}
]}
```

IDs follow the name rule below and are recorded as the lease holder
(`workerId`). Tokens are at least 32 characters. In [mixed deployments](../docs/design.md#deployment-modes),
`workerId` can also identify an embedded worker. Its ID is set by the
trusted application.

| Role | Grants |
| ---- | ------ |
| `producer` | Enqueue, get, find by unique key, list, cancel |
| `worker` | Fetch, and heartbeat/complete/fail/defer its own leases |
| `metrics` | `GET /metrics` |
| `admin` | Everything, including retry, delete, schedules, queue pause and resume, queues, stats, workers |

`queues` restricts a credential to exact names or prefixes ending in `*`.
Ordinary job operations report other queues' jobs as `not_found`; listing
requires a `queue` the credential may use, and fetching from a disallowed
queue is `forbidden`.
These restrictions apply to admin job operations too, and to inspecting,
pausing, and resuming one queue: a scoped admin may control only queues it
may use, and other queues are 403 `forbidden`. Global observability
(`GET /v1/queues`, `/v1/stats`, `/v1/workers`, and `/metrics`) requires both
the appropriate role and unrestricted queue access (omitted or empty
`queues`); scoped admin and metrics credentials receive 403 `forbidden`.
These endpoints include global queue names, worker descriptions and lifetime
counters and do not offer partial views. Grant an unrestricted admin or
metrics credential deliberately when global visibility is required.
Lease operations instead authorize by holder and lease ID; see [Leases](#leases)
for their job-existence and queue-scope contract.

## Jobs

Names (queues, job types, worker IDs, instances, schedules) are 1–128 letters, digits,
`.`, `_`, `:`, or `-`, starting with a letter or digit. Labels and
requirements are at most 16 pairs of 1–64 letters, digits, `.`, `_`, `/`, or
`-`.

```json
{
  "id": "01a16551ef519f85521452c6e9ab304b",
  "queue": "media.video-h264-720p-v1",
  "type": "media.process",
  "args": {"requestId": "…"},
  "uniqueKey": "media:processing:…",
  "requires": {"encoder": "nvenc"},
  "state": "active",
  "attempt": 1,
  "maxAttempts": 10,
  "deferrals": 1,
  "maxDeferrals": 100,
  "timeoutSeconds": 86400,
  "createdAt": "2026-10-22T20:33:50.123Z",
  "runAt": "2026-10-22T20:33:50.123Z",
  "startedAt": "2026-10-22T20:33:50.200Z",
  "cancelRequested": true,
  "progress": {"fraction": 0.42, "message": "encoding", "updatedAt": "…"},
  "lastError": {"code": "ffmpeg_failed", "message": "…", "attempt": 1, "at": "…"},
  "lastDeferral": {"code": "attempt_active", "message": "…", "at": "…"},
  "workerId": "render-win-01",
  "instance": "RENDER01-4242",
  "leaseDeadline": "…"
}
```

Optional fields are omitted when empty. IDs are 32 hex digits ordered by
creation time. `state` is one of `scheduled`, `pending`, `active`,
`retrying`, `deferred`, `completed`, `dead`, `cancelled`. `attempt` counts
claims, less any that were deferred; `deferrals` counts deferrals. The lease
ID is never part of a job.

`finishedAt` is the UTC time kiqd moved the job to `completed`, `dead`, or
`cancelled`. If lease expiry ends the job, this is the maintenance tick's
time, which can be later than the lease deadline. The field is absent for
`scheduled`, `pending`, `retrying`, `deferred`, and `active` jobs, including
active jobs with cancellation requested. Manual retry clears it when the
job returns to `pending`.

### Enqueue

`POST /v1/jobs` (producer)

```json
{"queue": "q", "type": "t", "args": {}, "uniqueKey": "k", "requires": {"k": "v"},
 "runAt": "2026-10-23T00:00:00Z", "maxAttempts": 5, "maxDeferrals": 100, "timeoutSeconds": 3600}
```

Only `queue` and `type` are required. `args` accepts UTF-8 JSON up to
`--args-limit` bytes (1 MiB) and 9,997 nested arrays or objects. Each array
or object counts as one level, including the outermost. Omitted args default
to `null`. The Go client omits empty args for both enqueue and schedule
registration. `maxAttempts` is
1–1000 (omitted or 0 selects 25); `maxDeferrals` is 1–10000
(omitted or 0 selects 100); `timeoutSeconds` is 0–604800 (0 means no limit).
`uniqueKey`, when supplied and nonempty, must be printable valid UTF-8 and
at most 256 bytes. The same rules apply to the decoded lookup query `key`;
invalid keys return 400 `invalid_request`. kiqd rejects malformed UTF-8 before
decoding the body or looking up a key. Unpaired UTF-16 surrogate escapes in
`uniqueKey` return 400 `invalid_request`. Valid surrogate pairs and a correctly
encoded U+FFFD are accepted. This escape check does not apply to `args`.
The Go client also rejects malformed key bytes before encoding an enqueue.
An omitted or empty enqueue key
disables uniqueness. A future `runAt` makes the job `scheduled`. After UTC
conversion and truncation to milliseconds, its year must be 0000–9999.
Excessive args depth or an out-of-range `runAt` returns 400 `invalid_request`
before a job is created.

Returns 201 `{ "job": Job, "created": true }`. If an unfinished job holds
`uniqueKey`, nothing is created and the response is 200 with that job and
`"created": false`, even when the other fields differ. Unique keys are global
across queues. If the existing holder is outside the caller's queue scope,
returns 404 `not_found` without a job payload or creating a second job.

### Read

- `GET /v1/jobs/{id}` returns the job.
- `GET /v1/jobs/by-unique-key?key=K` returns the unfinished job holding the
  key, or 404.
- `GET /v1/jobs?state=S&queue=Q&limit=N&cursor=C` returns
  `{ "jobs": [Job], "nextCursor": "…" }`, oldest first. `state` is required;
  `limit` is 1–500 (omitted or 0 selects 50). Pass `nextCursor` back for
  the next page; it is absent on the last page. Pages are offsets, so jobs changing state
  between requests can be skipped or repeated. A page can hold fewer than
  `limit` jobs while `nextCursor` is present, so keep paging until it is
  absent: a page ends early once its jobs' stored data or JSON would pass
  16 MiB, and jobs that change state or are deleted while a page is read are
  left out. The next page starts at the first job that did not fit. A
  page always holds at least one job when any remain, so a job larger than
  16 MiB is listed alone. Listing one queue costs the same however many
  jobs other queues hold.

Pagination cursors are nonnegative signed 64-bit offsets. An offset beyond the
current end returns an empty page without a continuation. Negative, malformed,
or overflowing offsets return 400 `invalid_request`.

The Go client rejects a successful response longer than
`Options.MaxResponseBytes` (64 MiB by default) with
`client.ErrResponseTooLarge` instead of decoding it. That holds a full page
and any single job under the default `--args-limit`; raise it along with
`--args-limit`.

### Cancel

`POST /v1/jobs/{id}/cancel` with `{}` (producer). A scheduled, pending,
retrying, or deferred job becomes `cancelled`. An active job stays active with
`cancelRequested: true` until its worker reports failure or deferral, or its
lease expires. The next heartbeat tells the worker to stop. Until then it
keeps its unique key: enqueueing the key returns it with `"created": false`, and `by-unique-key` still finds it. Finished jobs
are returned unchanged.

Cancel requires an empty JSON object, allowing surrounding whitespace.
Missing, malformed, non-object, nonempty, or trailing JSON bodies return
400 `invalid_request`; oversized bodies return 413 `invalid_request`.
Rejected requests leave the job unchanged.

### Retry and delete

- `POST /v1/jobs/{id}/retry` with `{}` (admin) makes a dead or cancelled job
  `pending` with its attempt and deferral counts reset; 409 `not_retryable` otherwise, or
  `unique_conflict` if another unfinished job now holds its key.
- `DELETE /v1/jobs/{id}` (admin) removes a finished job and returns 204; 409
  `not_terminal` otherwise.

Retry requires the same empty JSON object and applies the same body validation
and errors as cancel, before changing the job.

Redis rejects cancel and retry with 503 `unavailable` when the job is
quarantined for storage damage. Retention preserves its raw record. An
administrator can explicitly delete a quarantined job in a terminal state.

### Quarantined jobs

Redis can set a job aside during claim, promotion, lease expiry or a layout
upgrade. The job is not leased again, its unique key is
released, and its record is kept unchanged for the operator. `GET /v1/stats`
and `/metrics` report the current count. There is no quarantine listing route.

- `GET /v1/jobs/{id}` returns the record as stored, without marking it as
  quarantined. `state` is the one it had when it was set aside, so it can stay
  `pending` or `active` although nothing will run it. If a damaged field
  cannot be decoded or encoded, the response is 503 `unavailable`; if the
  stored ID is missing, 404 `not_found`. The Go client also rejects a
  returned job with an invalid queue, type, or state as `client.ErrProtocol`.
- Queue scope is checked against the stored `queue`. If that is the damaged
  field, a credential for the job's original queue can get 404, and one whose
  scope matches the damaged value can read it. Use an unrestricted credential
  to diagnose.
- `by-unique-key` skips quarantined records. Quarantine normally removes a
  job from state lists and counts. A stale index can still include it in
  both until cleanup. For example, an older server could cancel a quarantined
  job, leaving it in `cancelled` until retention detaches the entry.
- An unrestricted admin can delete a terminal record. For an unfinished
  job, `DELETE` returns 409 `not_terminal`. A scoped admin must also pass the
  queue check, which requires a decodable job.

The job response omits the lease ID and quarantine reason. For a rejected
cancel or retry that reaches the quarantine check, kiqd logs `KIQ quarantined`.
If a stored field fails to decode, kiqd logs the first failing field name
without the stored value or job ID. If encoding fails while measuring a
list page, kiqd logs `cannot encode job for list`. Encoding failures when
writing a response, including a single job or a fetch, return 503 without
an error log.

Reading a damaged record does not itself quarantine it. For example, a
truncated JSON value in small unstamped `args` can escape Redis validation.
A fetch can then return 503 **after** acquiring a lease and consuming an
attempt. A damaged finished record can cause a 503 for the entire list
page while `quarantined` is zero. Normal retention can prune finished
records that have no quarantine marker.

If a job disappears from lists with no quarantine marker, check
`GET /v1/jobs/{id}` with an unrestricted credential. For an otherwise
intact record, a missing or unrecognized Redis `state` returns HTTP 200
with an empty or unknown state. The Go client rejects both. A missing
field allows unique key reuse and makes `DELETE` return 404. An unknown
value can still hold the key and makes `DELETE` return 409 `not_terminal`.
See [Diagnosing quarantined jobs](../docs/design.md#diagnosing-quarantined-jobs)
for the operator procedure.

## Leases

All four lease operations (heartbeat, complete, fail, defer) require the worker
role and validate the lease ID and holding credential ID. They return JSON
404 `not_found` if the job is absent, including after deletion or retention
pruning, and 409 `lease_lost` for an existing job with a wrong lease or holder.
Redis returns 503 `unavailable` if a matching live lease belongs to a
quarantined job.
Queue patterns restrict fetching and ordinary job reads, but are not rechecked
on these lease operations: a holder may renew or settle an issued lease after
its queue scope is narrowed. A worker can therefore distinguish missing from
existing jobs even outside its scope; a rejection returns no job data.
Stop work and further outcome reporting on 404 or genuine `lease_lost`;
neither confirms an unacknowledged report. These rules assume authentication
and request validation succeeded; invalid bodies can return 400 first.

### Fetch

`POST /v1/fetch` (worker)

```json
{"instance": "RENDER01-4242", "queues": ["high", "default"], "labels": {"encoder": "nvenc"},
 "waitSeconds": 30, "leaseSeconds": 60, "concurrency": 2, "active": 1}
```

Claims the oldest ready job from the first listed queue that has one whose
`requires` the labels satisfy, however many incompatible jobs wait ahead. With none ready it waits up to `waitSeconds`
(0–60, omitted or 0 means no wait) and returns 204. `leaseSeconds` is 15–600
(omitted or 0 selects 60). `concurrency` describes the worker
for `GET /v1/workers`. The fetch `active` field remains accepted for
compatibility; the server calculates the listed active count from jobs.

Returns 200:

```json
{"job": Job, "leaseId": "64 hex digits", "deadline": "…", "heartbeatSeconds": 15}
```

The lease ID is a bearer credential for the lease; do not log it. Lease
operations below must come from the credential that fetched the job. Server
failure logs use route patterns, and client transport/body-read error text
redacts lease IDs while preserving wrapped error classification. Configure
proxy/access logs to redact lease path segments too.
The advertised heartbeat interval is a quarter of the lease, rounded down
to whole seconds (3, 15, and 150 seconds for 15, 60, and 600 second leases).
Use monotonic local timing for validity: start the initial budget at fetch
send time, including long-poll and response latency, rather than trusting
the absolute server deadline. If that conservative budget is exhausted,
discard the claim without starting work. `worker.Options.WaitSeconds` defaults
to half `LeaseSeconds` rounded down, capped at 30 seconds (7 seconds for a
15-second lease), and explicit waits must be shorter than the lease. This
worker safeguard does not restrict the HTTP API's 0–60 second wait range;
network delay can still exhaust the conservative budget.

### Heartbeat

`POST /v1/jobs/{id}/leases/{leaseId}/heartbeat`

```json
{"progress": 0.42, "message": "encoding", "leaseSeconds": 60}
```

`leaseSeconds` is required on **every** renewal, between 15 and 600;
omitted or zero returns 400 `invalid_request` without changing the lease.
Send the fetched duration on renewals. If you change it, recompute the
quarter-lease heartbeat interval. For example, shortening a 600-second
lease to 60 seconds makes the original 150-second interval unsafe.
Progress and message are optional. A fresh renewal sets the deadline to
now plus `leaseSeconds`, even when that shortens the lease, and records
progress (0–1) when present. `message` must be valid UTF-8 and contain at
most 1000 Unicode characters. A message without `progress` is validated and
leaves the existing progress, message and update time unchanged. Supplying
progress replaces the entire record. An omitted message then becomes empty.
A fresh heartbeat also refreshes the holding worker instance’s
`lastSeen`, preserving its queues, labels, and concurrency from fetch.

Returns HTTP 200 with `{ "deadline": "…", "cancel": false }`. For each
lease, kiqd orders renewals by its processing timestamp in UTC milliseconds.
The first renewal may share the claim timestamp. A heartbeat timestamped
before the claim or no later than the last applied renewal changes nothing
and returns the current deadline and cancellation flag with `"stale": true`.
Honor `cancel` even then. Keep the existing local validity budget and
cadence until a fresh renewal succeeds. An absent `stale` means false.
Update clients to honor `stale` before upgrading servers. A client that treats
every HTTP 200 as a fresh renewal can overestimate its remaining lease.
Serialize renewals because kiqd cannot detect reordering before it timestamps
the requests.

A heartbeat at or after the current deadline is `lease_lost`, even before
kiqd has expired the lease.
Send one at least every `heartbeatSeconds`. The Go worker bounds each
heartbeat request to half that interval and the remaining known validity.
After two missed attempts, a third can finish with half an interval
of margin before expiry (minus the 1 ms local rounding allowance), assuming the prior renewal response arrived before
the next scheduled attempt. Fresh renewals start their local budget at
request send time. Response latency consumes that budget. When `cancel` is
true, stop the work and report failure. Keep heartbeating until then.
409 `lease_lost` or 404 means stop immediately and discard the work.
Continue renewals during
outcome retries. If a heartbeat observes `lease_lost` while an outcome report
is in flight, allow that bounded report to finish: an acknowledged report
confirms the outcome; otherwise stop reporting. Never treat an unconfirmed
response as success.

### Complete

`POST /v1/jobs/{id}/leases/{leaseId}/complete` with `{}` returns 204.
The body must be a single empty object. Any other value, including `null`,
or trailing data returns 400 `invalid_request`. An oversized body returns
413 `invalid_request`. These errors leave the lease and job untouched.
If cancellation atomically records its request before completion, complete
returns 409 `cancellation_requested` without changing the active job, counters,
or unique key. The lease ID, holder, and deadline are checked before returning
this code; an expired, superseded, or conflicting lease still returns `lease_lost`.
Fresh heartbeats still renew the live lease and return `cancel: true`. Once work has
stopped, report failure with code `cancelled` under that lease to settle
cancellation promptly and release its unique key. Continue heartbeating during
settlement retries and repeat the failure operation after a lost response.
The failure report still validates the lease; `lease_lost` or 404 stops reporting.
Deferral or lease expiry also ends the job `cancelled`. A rejected completion has
no replay receipt and its repeats remain rejected. If completion wins first,
subsequent cancellation leaves it completed.
Older servers return `lease_lost` for this cancellation race; workers must
discard the result in that case and let lease expiry settle cancellation.
Repeating an accepted completion after a lost response also returns 204.
Acknowledgement requires 204; other successful HTTP statuses do not confirm completion. Storage or
context failures return 503 `unavailable` when a response can be sent. During
server shutdown, in-flight mutations drain for up to 15 seconds before
connections close. A transport error or lost response leaves the outcome
uncertain; delivery remains at least once.
See [Lease deadlines and repeats](#lease-deadlines-and-repeats).

### Fail

`POST /v1/jobs/{id}/leases/{leaseId}/fail`

```json
{"code": "ffmpeg_failed", "message": "short, safe description", "retryable": true, "retryInSeconds": 30}
```

`code` matches `^[a-z0-9_]{1,64}$`. The request `message` must be valid
UTF-8 with at most 1,000 Unicode characters (code points). Longer messages
return 400 `invalid_request`. Anyone who can read the job can see the message.

A retryable failure with attempts left moves the job to `retrying`, due
after `retryInSeconds` (0–604800) or the default backoff (`attempt⁴ + 15`
seconds plus jitter, capped at 30 days including jitter). Otherwise the
job is `dead`, or `cancelled` if cancellation was requested. The response
gives the resulting state, for example `{ "state": "retrying" }`. Repeating
the call returns the state the first call produced.

If Redis finds a missing or malformed stored attempt or attempt limit while
applying a new failure report, it returns 503 `unavailable`. The lease,
failure metadata and counters retain their previous values.

Omitting `retryInSeconds` uses the server's backoff; an explicit zero requests
immediate retry. The Go worker's `RetryAfter` helper rounds positive durations
to whole seconds, clamped to 1–604800; zero or negative durations omit the
override and use the server's backoff.

Codes recorded by kiqd itself: `lease_expired` (the lease ran out) and
`cancelled`. The worker runtime also reports `worker_stopped`, `timeout`,
`panic`, `invalid_args`, and `error` (any other error).
`worker_stopped` consumes the claim and requests immediate retry; the final
allowed attempt becomes dead. The Go worker checks `timeoutSeconds` at
handler return. Waiting for an in-flight heartbeat cannot cause an execution
timeout. Cancellation and forced shutdown during that wait can still override
an on-time success, failure or deferral. The worker discards results after lease
loss and keeps heartbeating during cooperative handler cleanup.

### Defer

The worker uses `unknown_job_type` deferrals for unsupported handlers, with the
server default delay and the job's deferral budget. Deploy matching handlers,
queues, or capability labels so a supporting worker can claim the job before
that budget is exhausted.

`POST /v1/jobs/{id}/leases/{leaseId}/defer`

```json
{"code": "attempt_active", "message": "short, safe description", "deferInSeconds": 30}
```

Hands the job back because the handler could not start it yet, for example
because the application still reports a running attempt or its API is
unavailable. The claim is not counted: `attempt` is decremented, `deferrals`
is incremented, `lastDeferral` records the call, and the job waits in
`deferred` until now plus `deferInSeconds` (0–604800; 0 means the default of
30). `code` and `message` follow the [fail](#fail) rules. The request message
must be valid UTF-8 with at most 1,000 Unicode characters (code points).

If cancellation was requested, the job becomes `cancelled`. Otherwise,
exceeding `maxDeferrals` makes it `dead` with the submitted code in
`lastError`. The generated `lastError.message` gives the deferral limit
and includes the full request message if supplied, so it can exceed 1,000
characters. Both terminal outcomes consume the attempt.

The response gives the resulting state, for example `{ "state": "deferred" }`.
Repeating the call returns the state the first call produced.

If Redis finds a missing or malformed attempt, deferral count or deferral
limit while applying a new deferral, it returns 503 `unavailable`. The lease,
job fields, indexes and counters retain their previous values.

The Go worker's `Defer` helper rounds positive durations to whole seconds,
clamped to 1–604800; zero or negative durations use the server default.

### Lease deadlines and repeats

For an existing job, heartbeat, complete, fail, and defer answer 409
`lease_lost` at or after the lease deadline, even when kiqd has not yet
expired the lease, and once the job has moved on, even for the credential
that held it. The one exception
is repeating the call that itself moved the job out of `active`: the same
operation with the same lease and credential returns the same answer (204,
or the state it produced) without changing anything, until the job is
fetched again or retried manually. A different operation under that lease,
or any report after kiqd expired the lease, is `lease_lost`. Deleting or
pruning the job removes its receipt; all four operations then return 404
`not_found`, including repeats of previously accepted reports.

## Recurring jobs

Every schedule route requires `admin` with unrestricted queue access. Names
are deployment-wide and an update can move future jobs to another queue.
Scoped credentials receive 403 `forbidden`, even for their own queues.

### Register or update

`POST /v1/schedules` returns 200 with a schedule summary on creation,
update or identical registration.

```json
{
  "name": "staff-digest",
  "cron": "0 8 * * 1-5",
  "timeZone": "Europe/Ljubljana",
  "skipMissed": false,
  "allowOverlap": false,
  "startPaused": false,
  "job": {"queue": "mail", "type": "staff.digest", "args": {"group": 7},
          "maxAttempts": 5, "maxDeferrals": 20, "timeoutSeconds": 300,
          "requires": {"region": "eu"}}
}
```

For a fixed interval, replace both cron fields with `intervalSeconds`.

```json
{"name":"cleanup","intervalSeconds":3600,"job":{"queue":"housekeeping","type":"cleanup"}}
```

- `name` follows the [name rule](#jobs). `job` follows [enqueue](#enqueue)
  validation and defaults. Omit `runAt` and `uniqueKey`. Non-null run times
  and nonempty unique keys are invalid. Jobs use the actual enqueue time.
- Supply exactly one cadence. `intervalSeconds` is a whole number from
  1 through 2147483647, measured from registration without drift.
  `cron` is at most 512 bytes, with five space-separated numeric fields
  for minute (0–59), hour (0–23), day of month (1–31), month (1–12)
  and weekday (0–7, Sunday is 0 or 7). Use `*`, numbers, inclusive ranges
  like `1-5`, comma lists, and steps on stars or ranges like `*/15` or
  `8-18/2`. Steps run from the first value and must be positive and no
  larger than the field's full range size. If both day fields differ
  from plain `*`, either can match. Expressions must have an occurrence
  in the next ten years. No seconds, aliases or named months or weekdays.
- Cron accepts an IANA `timeZone` up to 128 bytes (default `UTC`).
  Host-specific names such as `Local`, `localtime` and `posixrules` and the
  alternate `posix/` and `right/` trees are rejected.
  Nonexistent local minutes are skipped. A repeated minute
  gives two distinct occurrences. Intervals take no zone.
- All three booleans default to false. A tick coalesces overdue runs into
  one enqueue. With `skipMissed` it skips the overdue period when the
  stored next run is late by at least three maintenance intervals or five
  seconds, whichever is longer (five seconds by default).
  An unfinished last job skips the occurrence unless
  `allowOverlap` is true. Both skips advance to a future occurrence.
- `startPaused` applies only at creation. Re-registering keeps pause and
  last-run history. A new cadence starts in the future. Other changes
  preserve the next run. The last registration applied wins during a
  rolling deploy. Omitted schedules persist until explicitly removed.
  See [coordination and deployment](../docs/design.md#recurring-jobs).

### List and control

`GET /v1/schedules` returns 200 with all summaries ordered by name. Each
successful POST returns one such summary directly. The summary omits
job payloads. It contains `name`, `queue`, `type`, either `intervalSeconds`
or `cron` and `timeZone`, and the booleans `skipMissed`, `allowOverlap`
and `paused`. `nextRun` is present unless paused. `lastRun` and `lastJobId`
appear after the first enqueue. They record the last actual enqueue time
and job ID, including manual runs, even after job deletion.

```json
{"schedules":[{"name":"cleanup","queue":"housekeeping","type":"cleanup",
  "intervalSeconds":3600,"skipMissed":false,"allowOverlap":false,"paused":false,
  "nextRun":"2026-10-22T21:33:50Z","lastRun":"2026-10-22T20:33:50.123Z",
  "lastJobId":"01a16551ef519f85521452c6e9ab304b"}]}
```

| Request | Successful effect |
| --- | --- |
| `POST /v1/schedules/{name}/pause` | Stop automatic enqueues. Existing jobs are unaffected |
| `POST /v1/schedules/{name}/resume` | Start a new interval or wait for the next cron minute, without catching up paused time |
| `POST /v1/schedules/{name}/run` | Enqueue now even while paused, preserving the automatic cursor |
| `DELETE /v1/schedules/{name}` | Remove the registration and history, keeping existing jobs. Return 204 without a body |

The three action POSTs require `{}` and return 200. Pause and resume are
idempotent. A manual run honors overlap policy and can return 409
`schedule_busy`. A separate request may enqueue another job. Inspect the
last run before repeating after a lost response. An action or removal
racing another change can return 409 `schedule_changed`. Storage retries of
the original creation cannot restore a removed schedule. A separate HTTP
registration can create the schedule again. A missing name
returns 404 `not_found`. Invalid names, definitions and action bodies
return 400 `invalid_request` without mutation.

## Queues

```json
{"name": "media.probe-v1", "pending": 3, "latencySeconds": 12.5, "paused": true, "pausedAt": "2026-10-22T20:33:50.123Z"}
```

`pending` counts jobs ready to run and `latencySeconds` is how long the
oldest of them has waited; both keep growing while the queue is paused.
`pausedAt` is present only while `paused` is true.

Known queues are those a job was ever enqueued to, plus paused ones. A
queue name never needs to exist first: any valid name can be inspected,
paused, or resumed. An unknown queue is reported with zero `pending` and
`paused: false`. Pausing a queue makes it known, so a queue can be paused
before its first job; resuming one does not.

There is no queue-delete or automatic retirement operation. Known names stay
listed after their last job is deleted or pruned and after an empty paused
queue is resumed. Empty pauses persist through maintenance so pre-pausing
continues to protect future jobs. Retire a queue by stopping its producers
and draining or cancelling its work, then removing worker subscriptions;
pause it when new claims must stop. Pausing still accepts enqueues. Historical
names remain in listings and metrics, so keep queue names bounded.

- `GET /v1/queues` (admin, unrestricted queue access): `{ "queues": [Queue] }`
  for every known queue, ordered by name. All queues in one response are
  read at the same instant.
- `GET /v1/queues/{name}` (admin, queue in scope) returns the queue.
- `POST /v1/queues/{name}/pause` with `{}` (admin, queue in scope) stops
  new claims on every engine sharing the backend, including embedded
  engines, and returns the queue with `paused: true`. A fetch listing the
  queue skips it and still claims from its other queues. A fetch listing
  only paused queues waits as if they were empty and returns 204. Active
  jobs keep their leases, continue heartbeating, and observe cancellation.
  They can still complete, fail or defer. Enqueue, read, list, cancel,
  retry, and delete keep working, and scheduled, retrying, and deferred
  jobs still become `pending` when due. Pausing a paused queue changes
  nothing and keeps the first `pausedAt`.
- `POST /v1/queues/{name}/resume` with `{}` (admin, queue in scope) lets
  workers claim the queue's jobs again, oldest first as usual, and returns
  the queue with `paused: false`. Long polls on the replica that handled
  the request claim at once; other replicas notice within a second.
  Resuming a queue that is not paused changes nothing.

Both pause and resume return 200 whether or not they changed anything.
An invalid queue name or a body other than `{}` is 400 `invalid_request`
without changing anything. The pause is stored in the backend, so it
survives kiqd restarts with Redis and holds until a resume; it never
expires by itself.

## Operations

- `GET /v1/stats` (admin): `{ "states": { state: count }, "processed",
  "failed", "deferred", "quarantined" }`. `processed` counts finished attempts, including
  expired leases; `failed` counts failed ones, including cancelled attempts
  and expired leases; `deferred` counts deferrals. A deferral that hands the
  claim back is neither processed nor failed; one that ends the job
  (`cancelled` or `dead`) is both. Each attempt counts once. One response is
  a single snapshot of state indexes, lifetime counters and quarantine.
  `quarantined` counts damaged records currently set aside. It can overlap
  with stale state indexes, so adding it to the state counts can double
  count jobs. Quarantine leaves lifetime counters unchanged. The count falls when a
  record leaves quarantine. It is always 0 with the memory backend.
  Older servers omit this field, which the Go client treats as zero.
  When present, `quarantined` must be a nonnegative integer and appear
  only once at the top level. The Go client checks names after decoding
  JSON escapes. It returns `ErrProtocol` for `null`, an invalid count,
  a repeated count or a spelling that differs only in case. See
  [Quarantined jobs](#quarantined-jobs).
- `GET /v1/workers` (admin): `{ "workers": [{ "workerId", "instance", "queues",
  "labels", "concurrency", "active", "lastSeen" }] }` for worker instances that fetched
  or successfully heartbeated in the last 5 minutes (inclusive). `lastSeen`
  is the latest of those activities. `active` counts jobs in the `active`
  state held by that worker ID and instance, including expired leases
  awaiting maintenance; completion, failure, deferral, and lease expiry
  remove jobs from that count when they leave `active`.
- `GET /metrics` (metrics): Prometheus text with `kiq_jobs{state}`,
  `kiq_processed_total`, `kiq_failed_total`, `kiq_deferred_total`,
  `kiq_quarantined_jobs` (a gauge without labels, the `quarantined` count
  above; alert when it is not 0),
  `kiq_queue_pending{queue}`,
  `kiq_queue_latency_seconds{queue}`, `kiq_queue_paused{queue}` (1 while
  paused, otherwise 0), and `kiq_workers`. Pending and latency keep
  growing on a paused queue; exclude paused queues from latency alerts,
  for example with `unless on(queue) kiq_queue_paused == 1`. Job states and
  counters, queues, and workers are three snapshots taken one after another,
  so values from different ones can disagree by the changes in between.
- `GET /healthz` returns 204 while the process runs; `GET /readyz` returns
  204 when the backend answers, otherwise 503. Neither needs a token.

## Dashboard

With `--dashboard` set to `read-only` or `read-write`, kiqd also serves HTML
pages for browsers under `/dashboard/`. They are not part of the v1 contract:
paths, forms and markup can change, so programs should use the routes above.
With the default, `off`, these paths return 404.

All dashboard paths require HTTP Basic authentication with a credential's ID as
the user name and its token as the password. Encode colons in the ID as `%3A`.
Missing or wrong credentials
return 401 with `WWW-Authenticate: Basic`. Credentials without the `admin` role
or with a `queues` restriction return 403. Bodies of these errors are plain
text. `/v1` and `/metrics` accept only Bearer tokens.

- `GET /dashboard/`, `/dashboard/queues`, `/dashboard/jobs`,
  `/dashboard/jobs/{id}`, `/dashboard/schedules` and `/dashboard/workers` return pages.
  `GET /dashboard/assets/{file}` returns their stylesheet and icon.
- `POST /dashboard/queues/{name}/pause`, `.../resume`,
  `POST /dashboard/schedules/{name}/pause`, `.../resume`, `.../run`,
  `POST /dashboard/jobs/{id}/cancel`, `.../retry` and `.../delete` make a
  change for a form submitted from those pages, then answer 303. Forms must
  include a matching cookie and token, plus `Sec-Fetch-Site: same-origin`
  or, when that header is absent, an `Origin` matching the host. Failed
  checks and all changes in `read-only` mode return 403.

See the [dashboard guide](../docs/dashboard.md).

## Storage retries

Storage transport retries of enqueue and claim preserve their original result
and never create another job or lease another job. These receipts are internal:
a new HTTP request gets a new operation identity. Use `uniqueKey` to deduplicate
separate producer requests. An operation stamped before the maintenance
replay cutoff (normally 24 hours behind engine time) returns 503
`unavailable`. If this affects fresh requests, see
[Recovering from a future replay cutoff](../docs/design.md#recovering-from-a-future-replay-cutoff).
Replayed responses are historical snapshots and do not extend a lease deadline.
