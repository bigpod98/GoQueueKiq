# Design

GoQueueKiq is a background job system for Go, modelled on Sidekiq. It supports
jobs that run for hours on external workers, including Windows hosts with
outbound connections only.

## Deployment modes

A producer or worker can use a trusted in-process engine, an authenticated
kiqd gateway, or share queues with clients using the other mode.

```
trusted producer → LocalClient → Engine ─┐
trusted worker   → LocalClient → Engine ─┼─ Redis
remote clients   → HTTPS → kiqd → Engine ┘
```

**Embedded.** Construct a `server.Engine` with a backend and pass it to
`server.NewLocalClient(engine, workerID)`. The client calls Go methods
directly. It opens no listener and uses no bearer token. It has unrestricted
producer, worker and operator access to **every queue** in the backend.
Only embed it in processes trusted with storage access and the engine clock.
The worker ID must satisfy `kiq.ValidName` even for producer-only clients.
It identifies the lease holder and worker presence. It provides no
authentication. Allocate IDs separately from HTTP credential IDs and other
worker groups. Use distinct instances for processes sharing an ID.

**HTTP.** Use `client.New` for remote workers and producers, or whenever
roles and queue restrictions are needed. Only the gateway needs storage
access on their behalf. The CLI, HTTP health checks and Prometheus endpoint
require a running HTTP handler. Embedding the client alone exposes none.
An application can mount the optional [dashboard](#dashboard) in its own
HTTP server instead.

**Shared storage.** Each process opens its own Redis connection to the same
database and prefix. In-memory callers must share one backend object in one
process. Use compatible versions, synchronized [replica clocks](#replica-clocks)
and consistent retention, worker TTL and payload limits across all engines.
These requirements apply to producer-only processes too. Keep HTTP response
limits large enough for jobs written locally. Migrations and rollback must
account for every embedded process as well as kiqd. Local enqueue and resume
wake waiters on the same engine. Other engines poll within one second.

**Maintenance and shutdown.** Run `engine.Run(ctx)` in a goroutine on at
least one long-lived engine per store. Each kiqd already does this. Multiple
loops on separate engines are safe. Without ticks, recurring jobs stop
and scheduled work, retries and deferrals stay delayed. Expired leases go
unrecovered and cleanup stops.
Constructing a client and calling `worker.Run` start no maintenance. Cancel
the worker context to stop fetching and let it drain. If sharing an engine
with an HTTP handler, cancel the worker context before calling
`Engine.StopFetching` for HTTP shutdown. Keep the backend open
until workers, producers and maintenance have all returned. Allow time for
in-flight Redis socket reads during shutdown (see [topology](#topology)).
The application owns cancellation, joining the goroutines and closing the
backend. See the [example](../examples/embedded/main.go).

**Go API.** `worker.Options.Client` now has interface type `worker.Client`.
Existing assignments of `*client.Client` still work. Code that reads the
field to call producer or admin methods should retain the original client
separately. Both clients support the same job, lease and operator calls.
Local calls use engine validation on Go values, without HTTP body, encoding
or response size limits. Use valid UTF-8 and JSON. HTTP can compact JSON
and escape characters such as `<` in strings. Compare decoded argument
values across modes, since the raw bytes of `Job.Args` can differ.

Only fetch returns a lease ID. The client applies a 30-second context
timeout plus the fetch wait, subject to earlier caller deadlines and
[backend I/O limits](#topology).
The worker uses the same conservative monotonic lease budget in both modes.
Engine failures map to the same `client.Error` codes and retry classification.
Set `server.Config.Log` to capture unexpected backend failures. The engine
logs the operation name and diagnostic with the lease ID redacted. By
default it discards logs. Successful local pause and resume requests log the
queue and caller-supplied worker ID. That ID is unauthenticated.
Caller cancellation and deadlines remain context errors. Interrupting local
fetches with `Engine.StopFetching` returns `context.Canceled` and permanently
stops that engine from fetching. If the worker's own context is still live,
`worker.Run` drains and returns an error wrapping `context.Canceled`.
Delivery and settlement rules are unchanged.

## Components

```
producer (e.g. a media API) ─────HTTP──┐                   ┌──HTTPS── external worker (Windows, NVENC)
                                       ▼                   │
                                  kiqd ── Redis            ├──HTTP──── cluster worker (Linux)
                                       ▲                   │
                       kiq CLI ──HTTP──┘                   └── Prometheus (/metrics)
```

- **kiqd** (`cmd/kiqd`, `server`) hosts an engine for HTTP clients.
  It serves the [HTTP API](../api/http.md), authenticates every caller,
  applies queue policy, and runs maintenance ticks. Run several replicas
  against one Redis for availability; storage transitions need no leader,
  but replica clocks must be synchronized (see [Replica clocks](#replica-clocks)).
- **Backends** (`backend`) store jobs and apply each state transition
  atomically. `redisbackend` is the primary one; `memory` serves tests and
  single-process development. Any implementation must pass
  `backend/backendtest`.
- **client** is the Go HTTP client for producers, workers, and operators.
- **worker** is the runtime that fetches jobs, runs handlers with bounded
  concurrency, heartbeats, and reports outcomes.
- **kiq** (`cmd/kiq`) is the operator CLI.
- **dashboard** is an optional web interface for an engine, as an
  `http.Handler`. See [Dashboard](#dashboard).

The sections below use kiqd as the HTTP deployment example. The same
engine policies and backend semantics apply to embedded clients.

## Kept from Sidekiq

- Named queues; workers list them in strict order or with weights. All-zero
  weights use strict list order. If any weight is positive, each fetch orders
  queues randomly in proportion to weight, treating zero as weight 1 (it does
  not disable a queue). Weights must be nonnegative; `worker.New` rejects an
  effective total above the platform's maximum `int`.
- Jobs are a type name plus JSON args, interpreted by a registered handler.
- Retries with Sidekiq's backoff (`attempt⁴ + 15 s` plus jitter), 25 attempts
  by default, then the dead set; operators can retry dead jobs. Automatic
  delays, including jitter, are capped at 30 days before converting to a
  duration, so even high attempt budgets always schedule future retries.
- Scheduled jobs (`runAt`), processed/failed counters, queue latency, and a
  list of live worker processes.
- Middleware around handlers.

## Added

- **[Recurring jobs](#recurring-jobs).** Every engine can evaluate named
  cron and fixed-interval schedules. One storage transition records the
  next occurrence and creates the job across all replicas.
- **Leases with heartbeats and fencing.** A fetch leases a job for
  `leaseSeconds` (default 60). The worker heartbeats every quarter of the lease;
  each fresh heartbeat renews it. Every lease operation must present the lease ID
  and come from the credential that claimed it, and the lease ends at its
  deadline whether or not maintenance has noticed yet, so a worker whose
  lease expired cannot extend, complete, or fail it. This
  replaces Sidekiq's reliable fetch and suits hour-long jobs: crash recovery
  takes one lease length, not a fixed visibility timeout.
- **Unique keys.** Keys must be printable valid UTF-8, at most 256 bytes;
  enqueue and lookup validate the same representation. Enqueueing with a
  `uniqueKey` held by an unfinished job
  returns that job instead of creating another, which makes enqueueing
  idempotent and lets a producer re-enqueue everything it still wants after a
  crash. The key is released when the job completes, dies, or is cancelled.
  An active job whose cancellation is only requested keeps its key until it
  actually ends (see [Cancellation and unique keys](#cancellation-and-unique-keys)).
- **Cancellation of running jobs.** Cancelling an active job sets a flag that
  the next heartbeat returns; the worker cancels the handler's context with
  `worker.ErrCancelled` and reports it, and the job ends `cancelled`. If the
  worker vanishes, the job is cancelled when its lease expires.
- **Progress.** Handlers report a fraction and message, sent with a
  heartbeat (promptly, at most every 5 seconds) and visible on the job.
  A heartbeat message accompanies progress: without a fraction it is validated
  but not stored, leaving the previous progress record unchanged. A fraction
  replaces the record, with an empty message if none is supplied.
- **Capability routing.** Workers send labels (for example
  `encoder=nvenc`); a job's `requires` must all match for a worker to claim
  it. Prefer queues for coarse routing; requirements filter within a queue.
- **Deferral.** A handler that cannot start a job yet, because the
  application still reports a running attempt or its API is down, hands the
  job back with `worker.Defer`. The claim is not counted as an attempt; a
  separate `maxDeferrals` budget bounds how often this can happen. See
  [Deferral](#deferral).
- **Per-attempt timeouts**, enforced by the worker through the handler's
  context.
- **Queue pause.** Administrators pause and resume individual queues
  cluster-wide, for example before maintenance, without touching waiting or
  running jobs. See [Queue pause](#queue-pause).
- **Scoped credentials.** Roles (`producer`, `worker`, `metrics`, `admin`)
  and queue patterns per token; ordinary job operations hide other queues,
  including unique-enqueue results. Unique keys remain global: a collision with an
  inaccessible holder returns `not_found` and creates no replacement. Admin
  job operations obey queue scope too, as do inspecting, pausing, and
  resuming a single queue. Global observability (queues, stats,
  workers, and metrics) requires an appropriate role with omitted or empty
  queue restrictions; scoped credentials receive `forbidden`. Lifetime
  counters and workers spanning several queues cannot be safely attributed
  to a partial queue view. Lease operations authorize by holder and lease ID
  separately, as described below.

The engine validates nonempty args as a complete UTF-8 JSON value, including for
direct Go callers. Args can nest arrays and objects up to 9,997 levels deep.
This leaves three levels for the job list response within Go's 10,000-level
JSON decoder limit. Omitted/empty args default to `null`. Whitespace-only args
are invalid. The UTC millisecond-normalized `runAt` must have a four-digit
year so it round-trips through JSON and fits both backends' timestamp range.
HTTP request bodies must contain exactly one UTF-8 JSON value. The server
checks the bytes before decoding and rejects unpaired UTF-16 surrogate escapes
in `uniqueKey`. The Go client checks unique keys before encoding. This prevents
malformed keys from silently colliding with a key containing the Unicode
replacement character. Escapes in raw JSON args are preserved.
Lease IDs are credentials: server error logs use route patterns, and client
error strings redact lease segments and nested transport URLs while retaining
error classification through wrapping. Proxy access logs need equivalent
redaction.

The default Go HTTP client refuses all redirects, including same-origin
redirects and HTTPS-to-HTTP downgrades, and returns the redirect status as a
non-temporary `client.Error`. This prevents forwarding bearer headers,
lease IDs in URL paths, and request bodies to redirect destinations.
`AllowHTTP` permits a development base URL but does not enable redirects.
Callers supplying `client.Options.HTTPClient` own its transport and redirect
policy; it is used unchanged. Configure `CheckRedirect` to refuse redirects
(return `http.ErrUseLastResponse`), or explicitly ensure every destination
is trusted to receive credentials and lease requests. Dropping only the
Authorization header is insufficient because lease paths contain credentials.

## Delivery semantics

Delivery is **at least once**. A handler can run more than once for the same
job: after a crash or network partition (lease expiry), after a lost
completion response, or when a worker is stopped. Handlers must make their
effects idempotent and should fence their own side effects where duplicates
matter, for example by checking an attempt ID before accepting results.

A job's attempt counter increases at each claim. Lease expiry consumes an
attempt, so a job that crashes its worker repeatedly ends up dead rather than
looping forever. A deferral gives the claim back; it is bounded separately.

The Go worker rounds positive `RetryAfter` and `Defer` delays to the nearest
protocol second, with a minimum of one second and a maximum of 604800 seconds.
For example, 200 ms requests a one-second delay instead of an immediate retry
or the default deferral delay. Zero or negative handler delays retain the
server's backoff for retries and the default 30-second delay for deferrals.
The worker's shutdown report still explicitly requests an immediate retry.

### Recurring jobs

Register a `kiq.ScheduleRequest` with `RegisterSchedule` on an engine,
`server.LocalClient` or the Go HTTP client. A schedule name is unique in
one store. Its template accepts the usual queue, type, JSON args, worker
requirements, attempt and deferral budgets and timeout. Leave `RunAt` and
`UniqueKey` unset. Each occurrence creates a normal pending job with a
fresh ID, the engine's current time for creation and run time, and the same
defaults as enqueue. It can be retried, deferred, cancelled and pruned like
any other job. **At most one automatic enqueue per occurrence** still allows
multiple deliveries of that job. Make handlers idempotent.

**Time and downtime.** Use a fixed number of elapsed seconds or a five-field
[numeric cron expression](../api/http.md#recurring-jobs) with an IANA zone
(default UTC). The first run is strictly after registration. Intervals stay
aligned to that start even if ticks are late. Cron matches local civil
minutes. During a forward clock change absent minutes never run. During a
backward change both instants of a repeated minute are occurrences, subject
to the same missed and overlap rules. Choose UTC for a single fixed daily
instant. Go's embedded zone database is available when system files are
absent, including in the scratch image. Keep zone rules, payload limits,
tick intervals and [clocks](#replica-clocks) consistent across engines.

A tick that finds a due schedule advances to the first occurrence strictly
after its current time. By default it enqueues once for the entire overdue
period. With `SkipMissed`, the engine skips the whole overdue period once
the stored next run is late by at least three maintenance intervals or five
seconds, whichever is longer. This grace period accommodates normal tick
jitter and retries after a concurrent schedule change. With the default
one-second tick, a delay of five seconds counts as missed. For example,
an hourly job due at 08:00 and evaluated at 10:15 next runs at 11:00.
It creates one catch-up job at 10:15 by default and none with `SkipMissed`.
Keep the tick interval short
relative to the schedule. There is no burst of backfilled jobs.

**Overlap.** By default an unfinished last job consumes the occurrence
without creating a job. This includes pending, retrying, deferred and active
jobs, even after cancellation was requested. A completed, dead, cancelled,
deleted or pruned last job allows the next occurrence. Redis also ignores a
quarantined job. `AllowOverlap` bypasses this check. Only the most recently
enqueued job is checked. An older manually retried job or one left running
from a period of allowed overlap can still run concurrently. A schedule
pause stops automatic enqueues. A [queue pause](#queue-pause) stops claims
and can leave an enqueued job pending across several occurrences.

**Registration and rolling deploys.** Repeating a registration preserves
the cursor, pause state and history. `StartPaused` applies only at creation.
Changes to the job or policies apply to the next enqueue, including one
already due. Changing the cron expression, zone or interval starts a new
cadence in the future and discards any outstanding catch-up. Whitespace
between cron fields is normalized. Changes never modify existing jobs.
All schedule-aware engines evaluate the stored definition. When applications disagree,
the last registration applied wins, even from a restarting older host.
Register on startup or from one release step, and apply the desired
definitions again after retiring old writers. Omitted schedules persist.
Use `RemoveSchedule` explicitly after old registrars have stopped. Removal
forgets the schedule and its history and leaves its jobs alone. Registering
the same name later starts a new schedule with no overlap guard against old
jobs. Older engines without this feature ignore schedules. Keep at least
one upgraded maintenance loop running.

**Operations.** `Schedules` returns summaries in name order without payloads.
Last run means the last successful enqueue time, including manual runs.
Skips preserve it and the last job ID even if the job is gone. Pause and
resume are idempotent. Resume starts a fresh interval or finds the next
future cron minute, skipping paused time. `RunSchedule` also works while
paused and respects the overlap check. It leaves the next automatic run
unchanged. A second manual request is a separate enqueue attempt. After
a lost response, inspect the schedule and jobs before deciding to repeat
it. See [HTTP operations](../api/http.md#recurring-jobs) for conflicts.

**Coordination.** After ordinary backend maintenance each engine selects up
to 1,000 due names in time and name order, then reads and evaluates each
current record separately. Discovery issues no claim. The engine proposes
a new version, next time and optional job. One memory lock or Redis script
compares the old version, checks the previous job, inserts the job and
indexes if eligible, and replaces the cursor and history. A busy skip
advances only the cursor. Every write has a fresh version, including
recreation. A racing tick, pause or update invalidates a stale proposal.
A transport replay also cannot reuse a consumed version, even after the job
finishes or disappears. Schedule occurrences use this version check in
place of an enqueue receipt. Creating a schedule has no previous version to
check, so storage keeps a receipt keyed by its name and initial version.
A replay returns the original success without restoring a removed schedule.
The normal replay cutoff rejects stale job and schedule creation. A stored
time records how far automatic evaluation has advanced, so changing cadence
or resuming on a slower host cannot rewind it.
A fast host can still enqueue early or skip work. Redis retains schedules
across engine restarts. Memory needs the same live backend object.

### Storage operation replay

Enqueue uses its engine-issued job ID as an immutable operation identity;
claim uses its engine-issued lease ID. Every new enqueue (including after a
unique collision) and every new fetch poll uses a fresh identity. Transport
retries keep the identity and all arguments unchanged. Both backends record
the original response atomically with the operation, including enqueue's
`created` flag, unique collisions, and claims that found no work. A replay
returns that original snapshot without writing jobs, indexes, counters,
leases, attempts, or unique ownership. Claim continuations share the same
identity; only their final result needs a receipt, except on Redis for a
continuation that moved backwards after repairing damaged indexes (see
[Redis layout](#redis-layout)).

Receipts survive settlement, lease expiry, a later claim, manual retry,
deletion, and retention pruning. Thus a delayed enqueue cannot resurrect a
deleted job or reacquire a released unique key, and a delayed claim cannot
lease a second job. Responses are historical snapshots: replay does not
renew or authorize a lease, and a lease may already have expired or ended
by the time its response arrives. Normal deadline checks and handler
idempotency still apply. These storage receipts do not deduplicate separate
HTTP requests; a repeated HTTP enqueue creates a fresh operation, with
`uniqueKey` providing the documented producer-level deduplication.

Each maintenance tick proposes a replay cutoff 24 hours before the engine's
UTC time. Storage keeps the greatest cutoff seen. If the original operation
time (`CreatedAt` for enqueue, `Now` for claim,
`Through` for initial schedule registration) is strictly before the cutoff,
storage returns `backend.ErrOperationExpired` without mutation, even after
receipt deletion. Each tick removes at most its limit of older receipts,
oldest first; cleanup backlogs do not weaken fencing. Both backends keep
receipts ordered by operation time (a heap in memory, a sorted set in Redis),
so a tick's cleanup work follows the receipts it removes, not the unexpired
ones it leaves. At the cutoff itself receipts remain
valid. The cutoff never moves backwards. Backend embedders must supply
`Tick.ReplayBefore` to bound storage (zero leaves it unchanged); they choose
the retention window and must never reuse operation identities or change
their original timestamps. All cutoff times come from the engine, not Redis.
A stale operation returns HTTP 503 `unavailable`. If fresh requests fail
too, see [Recovering from a future replay cutoff](#recovering-from-a-future-replay-cutoff).

Receipt storage adds one response snapshot per enqueue or completed
claim operation during this window, including empty polls, and one small
receipt per schedule creation. Repairing damaged
Redis indexes can also add small rewind receipts with the same cutoff. Size Redis for
that traffic and keep the no-eviction requirement. Upgrade all writers
before relying on replay safety; older scripts do not honor receipts. Existing
job IDs without receipts are protected from overwrite, returning their current
job with `created: false`; original responses from before upgrade cannot be
reconstructed.

If the reply to a successful manual retry or delete is lost, repeating the
request may return `not_retryable` or `not_found`.
They do not have these operation identities or receipts. Read current state
before deciding on a new operator action; neither error proves that the
original action failed. In particular, a new retry after intervening transitions
is a new state-dependent action, not replay of an original result.

### States

```
           ┌────────── runAt reached ──────────┐
scheduled ─┘                                   ▼
                    enqueue ──────────────► pending ◄──── retry delay / lease expired / deferral delay
                                               │                         ▲
                                             claim                       │
                                               ▼                         │
                                            active ── retryable failure ─┤ (retrying)
                                         ╱    │    ╲  ╲── defer ─────────┘ (deferred)
                                 complete   failure  cancel requested
                                    ▼     (no retry)     ▼
                               completed     dead     cancelled
```

Cancelling a scheduled, pending, retrying, or deferred job cancels it
immediately.
An active job only records the request; it becomes `cancelled` when its
worker reports a failure or deferral or its lease expires. Cancel and Complete
are ordered atomically: if Complete wins first, the job stays completed and
repeated Complete succeeds. If Cancel records its request first, Complete
returns `cancellation_requested` without mutation or a report receipt under a
live matching lease. An expired or mismatched lease still returns `lease_lost`.
This rejection leaves the lease live. Fresh heartbeats still
renew it and return the cancellation flag. Failure, deferral, or lease
expiry ends it cancelled; until then it keeps its unique key
and no processed/failed counter is incremented. A completion acknowledgement
therefore always confirms a completed job.
`completed` and `cancelled` jobs are pruned after `--completed-retention`
(24 h), `dead` jobs after `--dead-retention` (30 days). A dead or cancelled
job can be retried manually with fresh attempts.

The HTTP cancel, manual retry, and complete operations require an empty JSON object.
They validate the complete body, including its size, before invoking the
engine. An invalid body leaves the job and its lease unchanged.

### Deferral

A handler sometimes learns, before doing any work, that the job cannot run
yet: the application still shows a running attempt whose worker crashed, or
the application's API is unavailable. Failing the attempt as retryable would
spend one of the job's `maxAttempts` on a wait, so a job could die with the
application's own attempt budget untouched. Instead the handler returns
`worker.Defer(code, delay, err)`, and the worker calls the lease's `defer`
operation. The job then:

- gives its claim back: `attempt` is decremented, so the next claim reuses
  the same attempt number and `lastError` is untouched;
- counts the deferral: `deferrals` is incremented, `lastDeferral` records the
  code, message, and time, and the lifetime `deferred` counter
  (`kiq_deferred_total`) grows;
- waits in `deferred` until `runAt`, now plus the requested delay (default
  30 s), then becomes `pending` like a retry.

Deferral is bounded by the job's `maxDeferrals` (default 100, set at
enqueue). A deferral that exceeds the budget consumes the attempt and makes
the job `dead`, with `lastError` carrying the deferral's code and the
message that the limit was reached. Cancellation still wins: deferring a job
whose cancellation was requested ends it `cancelled`. Both of these consume
the attempt, so they count as processed and failed; an ordinary deferral
counts as neither. Every `defer` must present the lease ID from the holding
credential and is rejected with `lease_lost` once the lease expired or the
job moved on; repeating it after a lost response returns the state the first
call produced (see [Lease deadlines and repeated
reports](#lease-deadlines-and-repeated-reports)). Manual retry resets
`deferrals` along with `attempt`.

kiqd accepts up to 1,000 Unicode code points in a `fail` or `defer` request
message. The Go worker shortens longer handler errors to 999 code points
and an ellipsis before sending them. When a job dies from too many
deferrals, kiqd records `deferred more than N times` in `lastError.message`,
appending `: ` and the full message if supplied. With `maxDeferrals` set to
its maximum of 10,000, the prefix adds 32 code points. Even fully escaped,
this fits the Redis metadata budget. Applying the input limit again would
discard part of a valid diagnostic, so kiqd keeps both the cause and the
worker's explanation.

Defer only before the handler has caused any effect. Once work has started,
the outcome is a success or a failure, and the delivery budget applies.

### Lease deadlines and repeated reports

A lease is live while its job is `active` under that lease ID and holder and
kiqd's clock is strictly before the lease deadline. At the deadline it has
expired, even if no maintenance tick has run yet: heartbeat, complete, fail,
and defer are rejected with `lease_lost` and leave the job untouched, so a
late heartbeat cannot revive the lease. A [maintenance tick](#maintenance-capacity)
processes the expiry when it reaches the job. kiqd supplies the time and
backends check it atomically with the change.

For each live lease, the engine timestamps heartbeats in UTC milliseconds.
The first may share the claim timestamp. Each subsequent heartbeat must
be strictly later than the last one applied, including renewals without
progress. The first applied renewal wins a tie. A timestamp before the claim
or one already superseded is stale. After validating the lease, storage
returns the current deadline and cancellation flag with `stale: true` and
changes nothing, including progress, worker presence and both active indexes.
A fresh heartbeat sets the deadline to its timestamp plus the requested
duration, even if this shortens the lease.

The comparison, update and response snapshot share one lock or Lua script.
Repeating an applied storage request with the same timestamp returns
`stale: true`, including after a lost response. Redis stores `renewedAt`
on the job hash and clears it on every new claim.
A missing field on a pre-upgrade lease means no renewal time is known.
Upgrade workers before kiqd so that they honor `stale` responses. Older
workers can treat a stale reply as a fresh lease and overestimate their
remaining time. Upgrade all kiqd replicas before relying on ordering.
Requests delayed before
reaching kiqd receive a timestamp when processed, so clients should serialize
renewals and avoid resending old progress or duration changes as new requests.

Complete, fail, and defer are reports. The report that moves the job out of
`active` is recorded with its operation and the state it produced. Repeating
that same operation with the same lease, for example after a lost response,
succeeds without changes and returns the recorded state, even after the
lease deadline and after a retrying or deferred job became `pending` again.
This lasts until the job is claimed again, retried manually, deleted, or
pruned. While the job exists, everything else under the old lease is
`lease_lost`: a different operation (a `fail` after a `defer`, a `complete`
after a `fail`), a heartbeat, and every report after maintenance expired
the lease, whether the job went
back to `pending` or ended `dead` or `cancelled`.

All four lease endpoints return `not_found` when the job is absent, including
after deletion or retention pruning; there is then no report receipt to replay.
For an existing job, a wrong lease or holder returns `lease_lost`. Fail and
defer first read the job so the engine can calculate retry times and deferral
errors; their backend transition still atomically checks the lease, so that
read does not authorize a stale report. Retry policy stays in the engine.

Lease authorization uses the worker role, lease ID, and holding credential ID.
Queue scope controls fetch and ordinary job visibility, but lease endpoints
do not recheck it: a holder can renew or settle an already-issued lease even
if its queue permissions were narrowed on restart. Consequently a worker can
distinguish an absent job (404) from an existing job with a mismatched lease
(409), including outside its queue scope, without receiving the job's data.
This limited existence disclosure is part of the current contract; queue
scope is not complete job-existence isolation for lease requests. A worker
must stop work and further outcome reporting on either `not_found` or genuine
`lease_lost`; neither confirms an unacknowledged outcome.

### Replica clocks

Every engine, including embedded instances running maintenance, must use a
synchronized wall clock, for example maintained by NTP. The engine supplies
UTC times at millisecond precision; Redis does not supply an authoritative
clock and atomic scripts do not reconcile clocks between replicas. A fast
replica can expire another replica's lease early, promote scheduled jobs
early, prune retained jobs early, or age workers out early. A slow replica
can accept a report beyond the real lease duration or stamp a fresh request
as stale. There is no configured skew allowance or bound enforced by kiqd.

Monitor clock offsets and keep them small relative to the shortest configured
lease (15 seconds minimum), heartbeat interval, and scheduling requirements.
Remove a replica with an unsynchronized or jumping clock from both request
handling and maintenance until its clock is corrected. Taking
`max(existing, new)` for a deadline or last-seen time only prevents that value
from moving backwards; it does not fence a fast replica's expiry decisions or
make a slow replica reject an expired lease. It is not a solution to clock
skew. Strict timing safety under arbitrary replica skew is not provided;
applications still need idempotency and side-effect fencing.

#### Recovering from a future replay cutoff

A maintenance tick on a replica 27 hours fast can put the shared
[replay cutoff](#storage-operation-replay) three hours ahead of real UTC.
Even after that replica stops, correctly timed enqueues and fetches can
return 503 `unavailable` while `/readyz` still succeeds.

1. **Confirm the cause.** Look for `request failed` with
   `error="operation replay window expired"`. Check kiqd logs for
   `POST /v1/jobs` or `POST /v1/fetch`, or the embedded engine's
   `Config.Log` for `operation=Enqueue` or `operation=Fetch`.
   An isolated delayed operation can also produce this
   error. Have a Redis operator run `GET {kiq}:replay:before` on the primary,
   substituting the configured prefix. Compare the Unix milliseconds with
   trusted UTC and the clock on every engine host.
2. **Fence all affected replicas.** Hold new enqueues and fetches. Stop
   every replica with a skewed or unverified clock and prevent restarts
   until synchronization is stable. Removing a replica from the load
   balancer alone leaves maintenance running.
   Include any separate engines running ticks. Recheck the cutoff after
   fencing in case another tick advanced it.
3. **Preserve the cutoff.** Never lower or delete `replay:before`. The
   advancing tick may already have removed receipts. Without the cutoff,
   an old enqueue could recreate a deleted job or an old claim could lease
   another job. Restarting kiqd or running correctly timed ticks cannot
   roll the cutoff back.
4. **Reconcile before resuming.** Compare job and lease state with the
   application's records. Check for early promotions, expired or future-dated
   leases, redeliveries and premature retention pruning. Account for work
   already performed and fence duplicate side effects before resubmitting
   uncertain work.
5. **Wait for the clock to catch up.** Resume enqueues and fetches on this
   prefix only when every serving engine's synchronized UTC in milliseconds
   reaches or exceeds the stored cutoff. Verify fresh HTTP requests succeed.
   Operations stamped strictly earlier must still fail after receipt cleanup.
   Never advance clocks artificially or retimestamp a storage retry.

**If waiting would cause an unacceptable outage**, rebuild the queue only
if the application has an independent, authoritative record of outstanding
work. This is a new queue with no prior leases, unique keys, pauses, counters
or replay history. It cannot safely accept retries from the old queue.

1. Stop every kiqd replica and embedded engine, including maintenance.
   Block producers, workers and automated restarts. Account for in-flight
   requests, disable retries and fence handlers that could still write
   results. Preserve the old prefix, cutoff and receipts for reconciliation.
2. Start synchronized replicas on a new, empty, non-overlapping
   `--redis-prefix` such as `{kiq-recovery}:`. Keep them isolated from
   old traffic, for example with a separate endpoint and fresh credentials.
   Restore queue pauses before admitting workers.
3. Reconcile against application records, including completed side effects,
   cancellations and scheduled times. Enqueue only confirmed outstanding
   work as fresh HTTP requests with new operation identities. Verify queue
   counts and a controlled delivery before reopening traffic. Keep the old
   writers fenced. Never replay old storage commands into the new prefix.

**Potential engine safeguard.** A future engine could suspend requests and
ticks when its clock diverges from a trusted time reference. This would
trade availability for protection against bad timestamps. A local jump
check alone misses a clock already fast at startup. The engine would own
that policy and backends would still enforce the monotonic cutoff.

### Counters

`processed` counts attempts that ended: completed, failed, cancelled, or
expired. `failed` counts the same except completions; a lease expiry counts
as both, whatever state the job moves to. `deferred` counts accepted
deferrals; one that hands the claim back counts as neither processed nor
failed, and one that ends the job (`cancelled` or `dead`) counts as both.
Each attempt is counted once: repeated reports, late reports, and
overlapping ticks from several replicas do not count it again.

### Summary snapshots

`Stats`, `Queues`, `Queue`, and `Workers` each return one atomic snapshot,
in both backends. With healthy indexes each job counts toward exactly one
state. The lifetime counters and the sizes of all state indexes reflect the
same instant. Redis reads the size of `quarantine` in that snapshot too.
Quarantine removes the job from its current state index, but stale entries
can overlap the [quarantine count](#diagnosing-quarantined-jobs) until
cleanup. The memory backend always reports zero quarantined jobs.

In one `Queues` result the queue names and every queue's pending
count, oldest job, and pause time describe the same instant, across queues
too. Pause and resume return the queue's summary from the same atomic step.

Separate calls are separate snapshots. `/metrics` calls `Stats`, `Queues`,
and `Workers` in turn, so a scrape is coherent within each of them but not
between them: a job may be pending in `kiq_jobs` and already claimed in
`kiq_queue_pending`. Derive alerts from one family, or tolerate a difference
that lasts a single scrape.

Redis reads each summary in one script, which holds up other commands while
it runs. `Stats` reads a fixed number of keys. `Queues` makes at most two
short index reads per known queue name and never reads jobs, so it grows with
the names, not the backlog: about 5 µs per name, or 5 ms for 1,000 names and
50 ms for 10,000, on one development machine. A snapshot across all queues
cannot be split into smaller calls, which is another reason to keep queue
names bounded (see [Queue pause](#queue-pause)).

### Cancellation and unique keys

A unique key is held until its job is `completed`, `dead`, or `cancelled`.
Cancelling an active job only requests cancellation, so the job keeps its
key, and enqueueing the same key returns that job with `created: false` until
its worker stops and reports, or its lease expires. A producer that cancels
and then wants a fresh job must wait until the old one is `cancelled` (poll
the job, or `GET /v1/jobs/by-unique-key` until it returns 404) or rely on a
reconciler that enqueues again later. Uniqueness is not relaxed for jobs
being cancelled, because their handler may still be running.

### Worker lease timing

Workers track initial validity from the local monotonic fetch send time plus
the requested duration, minus one millisecond for server timestamp rounding.
This deliberately includes long-poll, claim, and response latency. Absolute
server deadlines are informational; clock skew must not change local execution
time. A claim whose conservative budget has already expired is discarded
without running its handler, even if the server may still consider it active.
The Go worker defaults its long poll to half the lease duration (rounded
down to whole seconds), capped at 30 seconds: a 15-second lease waits at
most 7 seconds by default. Explicit waits must be shorter than the lease
duration. This leaves budget for late arrivals; arbitrary response delay
can still exhaust it, and discarded claims recover by normal expiry. HTTP-only worker clocks need not be
synchronized with kiqd; the kiqd replicas themselves still require the
synchronization described above.

If a still-valid claim arrives with less than one heartbeat interval left,
the worker schedules its first renewal after a quarter of that remaining
monotonic budget, even when the handler reports no progress. After the first
heartbeat attempt it uses the ordinary interval. Expired claims are still
discarded; early renewal does not refund fetch latency or use the server's
absolute deadline.

The server advertises a quarter-lease interval, rounded down: 3/15/150 seconds
for 15/60/600-second leases. Workers cap heartbeat RPCs to half the interval
and the remaining known validity. With renewals on that cadence, two missed
attempts leave enough time for a third request and half an interval
of margin, minus the one-millisecond rounding allowance. Delayed responses consume the budget; this is not a guarantee
against arbitrary network delay or scheduler stalls. Successful renewals use
their local monotonic send time, minus one millisecond, for the next budget.

A renewal is accepted locally only after HTTP 200 with a nonzero deadline,
an explicit boolean cancellation flag and no `stale: true`. On a stale
response the worker honors cancellation and keeps its existing monotonic
budget. Older servers omit `stale`. Invalid successful responses do
not extend validity. Failure and deferral acknowledgements require HTTP 200
and a state that their operation can produce; completion requires HTTP 204.
Missing, null, or malformed responses never confirm an outcome. These protocol
errors are permanent client errors; an uncertain report may still have
committed, so delivery remains at least once. Absolute deadlines are validated
for presence and format, never compared to the worker wall clock.

Every heartbeat must specify `leaseSeconds` (15–600). An omitted or zero
value returns `invalid_request` without mutation. Clients that change the
lease duration must also adjust their heartbeat cadence. Handler
`Progress(NaN, ...)` is ignored, retaining
the last valid progress so JSON serialization cannot prevent renewal.
Subsequent valid updates continue normally.

### Sizing leases for external workers

Set `worker.Options.LeaseSeconds` explicitly for high-latency outbound HTTPS
connections, including Windows workers. Zero selects 60 seconds; accepted
lengths are 15–600 seconds. Job duration is separate: an hour-long handler
can retain a short lease through renewals, while `timeoutSeconds` limits an
individual attempt. Increasing the lease also delays crash recovery and
redelivery after a partition, and increases the time before a vanished
worker's cancellation finishes. It does not change at-least-once delivery.

For lease length `L` in whole seconds and advertised heartbeat seconds `H`,
the current Go worker uses `I = min(max(1, H), max(1, floor(L/4)))` seconds.
The server normally supplies `H = floor(L/4)`. Each heartbeat RPC has a
deadline at the earlier of the known local lease deadline and request start
plus `I/2`. The Go client's own request timeout (30 seconds by default), a
custom HTTP client's timeout, or a proxy timeout can shorten it further.
Raising the client's timeout alone therefore does not enlarge the worker's
heartbeat budget. At the default `L=60`, `I=15` seconds and the worker's RPC
cap is 7.5 seconds; at `L=120`, they are 30 and 15 seconds. These are request
budgets, not guaranteed WAN latency tolerances.

Measure complete HTTPS request times (including connection setup, proxy and
server work) and scheduler pauses, then choose a lease with room for slow
requests, missed renewals, and the conservative fetch budget described above.
Long-poll waiting (`WaitSeconds`) also consumes that initial budget, so size
it together with the lease and keep it shorter than the lease. The heartbeat interval and RPC cap
scale with the lease, but a shorter transport timeout still applies. Test
under representative delay and packet loss, and observe heartbeat failures
and lease expiry before relying on a setting. No fixed network-latency bound
is promised.

The same worker timing and HTTP behavior apply on Windows; workers still
need only outbound HTTPS and no Redis access. Sleep, hibernation, a network
change, or process suspension may exhaust a lease. Resume does not restore
ownership: handlers must observe context cancellation and fence side effects.
Graceful shutdown begins when the embedding application cancels `Run`'s
context. The example listens for `os.Interrupt` and SIGTERM, but Windows
service shutdown must be wired by the host application; Unix signal delivery
must not be assumed. Handlers stop cooperatively, so a Windows cross-build
alone does not prove suspend/resume or service-stop behavior.

### Worker outcomes and cancellation

Renewals continue during handler cleanup and outcome RPC retries. Every
outcome attempt is bounded by the known conservative lease deadline and a
30-second maximum; later attempts may use validity extended by heartbeats.
Each report operation is attempted at most five times. Genuine lease loss stops further
reporting. A heartbeat may observe the transition caused by a simultaneous
report and return `lease_lost` before its response arrives. That loss decision
waits for the bounded report: confirmed success remains confirmed; any error
stops retries. Only acknowledged reports produce completion, failure, or
deferral success logs. Unconfirmed reports retain at-least-once uncertainty.

If cancellation wins after the handler returns but before completion, the
`cancellation_requested` response distinguishes that live lease from genuine
lease loss. The worker promptly reports failure with code `cancelled`, releasing
activity and uniqueness when acknowledged. It checks conservative validity
again before sending, and the server fences the failure by lease ID, holder,
and deadline as usual. Retries repeat failure rather than completion so a lost
settlement response replays its receipt and never counts the attempt twice.
Genuine `lease_lost` or 404 never triggers a new outcome report. Older servers
return `lease_lost` for this race, so their cancellations settle at lease expiry;
upgrade kiqd and workers to obtain prompt settlement.

The worker checks the monotonic execution deadline when the handler returns.
Returning at or after the deadline counts as a timeout even if the timer
has yet to fire, unless another cause cancelled execution first. Time spent
waiting for an in-flight heartbeat cannot turn an on-time success, failure
or deferral into a timeout. If execution already had a cancellation cause,
that first cause stands. Otherwise server cancellation and forced shutdown
can still override the result during that wait.
Timeout reports a retryable `timeout`, user cancellation reports
`cancelled`, and forced shutdown reports retryable `worker_stopped`.
These causes override nil, ordinary errors, and `Defer`. A timed-out or
stopped handler cannot refund its claim by deferring.
A lost lease always discards the result, even if another cause was recorded
first. The worker sends no completion, failure, or deferral after lease loss.

Cancellation is cooperative. Handlers must observe `ctx.Done()`, stop their
effects, and finish cleanup before returning. Timeout and `ShutdownTimeout`
signal cancellation; they cannot forcibly terminate Go code or bound cleanup
duration. The worker keeps renewing leases throughout handler cleanup to
avoid introducing overlapping execution by deliberately abandoning a live
handler. Use process isolation with a separately designed termination and
fencing protocol if hard termination is required.

Workers sharing a queue should register all its types, or use separate queues
or capability requirements to route jobs to supporting workers. An unsupported
type is handed back with `Defer("unknown_job_type", 0, err)`, using the server's
default delay (30 seconds) and the job's separate `maxDeferrals` budget.
It does not spend a delivery attempt or declare the type permanently invalid:
a supporting worker may take the next claim. If unsupported workers repeatedly
claim it, the deferral budget eventually makes it dead. Configure routing to
avoid that outcome; there is no guarantee of a supporting worker winning the
next claim.

### Worker shutdown

On SIGTERM the worker stops fetching and gives running jobs
`ShutdownTimeout` (30 s) to finish. Then it cancels their contexts with
`worker.ErrShutdown` and reports `worker_stopped`, which consumes the already
claimed attempt. It retries immediately on another worker only while
`attempt < maxAttempts`; on the final allowed attempt (including
`maxAttempts=1`) it ends dead. Shutdown never refunds a delivery attempt.
A fetch interrupted mid-flight may leave a job leased to nobody; it is
reclaimed when the lease expires.

Non-temporary fetch errors stop fetching. These include successful responses
that fail JSON decoding (including empty, malformed, incorrectly typed, or
trailing data), responses exceeding `client.Options.MaxResponseBytes`, local
request/configuration errors, and HTTP errors other than 408, 429, or 5xx.
In particular, 400, 401, 403, 404, and returned 3xx errors are permanent;
an unknown fetch route must not retry forever. The worker drains existing
jobs with the same shutdown grace and cooperative cleanup rules, then returns
an actionable `Run` error wrapping the original error. Fix credentials, queue
permissions, endpoint/protocol compatibility, or the response limit before
restarting. A fetch whose response is lost or invalid may already have leased
a job; that unhandled claim is recovered through normal lease expiry.

Transport failures (including interrupted successful response bodies), request
deadlines, HTTP 408, HTTP 429, and HTTP 500–599 keep retrying with bounded
exponential backoff while the worker's parent context remains live. An HTTP
error's status determines retry classification even if its diagnostic body is
malformed, oversized, or unreadable. Explicit context cancellation is not
temporary; ending the parent context stops fetching and drains without a fetch
error. `client.Temporary` preserves these classifications through error
wrapping and does not itself retry requests or make mutations safe to repeat.
Every successful fetch resets the consecutive failure count, including an
empty long poll, so a later failure starts again at the first retry delay.


The example worker logs `Run` failures and exits with status 1 so a process
supervisor can detect them. Normal shutdown on SIGINT or SIGTERM exits with
status 0 after draining jobs.

### Queue pause

An administrator pauses a queue with `POST /v1/queues/{name}/pause` (`kiq
pause`) and resumes it with `.../resume` (`kiq resume`). The pause is a
backend record, so every engine sharing the storage obeys it at once
and it survives kiqd restarts with Redis; it holds until resumed and never
expires. The engine supplies the pause time; the backend holds no policy
beyond refusing to lease.

A paused queue issues no new lease. Claim checks the pause atomically with
the claim itself: a claim either completed before the pause took effect or
skips the queue and still considers the worker's other queues, so other
queues keep dispatching. On Redis, every bounded call of a multi-call
claim checks again, including the call that continues inside the queue,
so no lease is issued from a queue paused partway through a claim. A queue
resumed partway through a claim may not be revisited by that claim; the
next one finds its jobs.

Nothing else changes. Jobs keep every field: state, attempt and deferral
counts, run times, requirements, unique keys, and errors. Active jobs keep
their leases and heartbeat, complete, fail, or defer, and observe
cancellation exactly as before; lease expiry still returns them to
`pending` (consuming the attempt), where they wait. Maintenance still
promotes due scheduled, retrying, and deferred jobs to `pending`.
Enqueue, unique-key lookup, list, cancel, retry, and delete are available.
On resume the queue's jobs are claimed oldest first as usual. Pending
counts and latency keep growing while paused, which `kiq_queue_paused`
lets alerts account for.

Pausing does not drain or cancel running work: to wait for a quiet queue,
pause it and list its `active` jobs until none remain. Pause and resume
are idempotent and return 200 either way; a repeated pause keeps the
first pause time. Pausing a queue no job has used yet makes it known, so
it can be paused ahead of its first job; resuming an unknown queue does
not record it. Scoped admins may pause, resume, and inspect only queues
within their scope; producers, workers, and metrics credentials may not.

Queue retirement is operational, not a storage transition: stop producers and
remove the queue from worker subscriptions once its work has drained, or pause
it to prevent new claims while cancelling unwanted waiting work. A pause does
not reject new enqueues. Known queue names are retained indefinitely, even
after their last job is deleted or pruned and even after an empty paused queue
is resumed. There is no queue-delete API or automatic retirement. In particular,
maintenance must not remove an empty queue's pause: pre-pausing must survive
until its first job arrives. Historical names remain in queue listings and
metric series, so reuse a bounded set of queue names.

A long poll waiting on a paused queue behaves as if it were empty. Resume
wakes long polls on the replica that served it immediately; other
replicas claim within their one-second poll interval. Queue pause is
unrelated to `Engine.StopFetching`, which permanently ends one engine's
fetches during shutdown, and to worker shutdown, which stops one worker.

Engines from before queue pause do not check it and keep leasing
from paused queues; upgrade every replica before relying on a pause.
Redis creates the `paused` hash on the first pause.

### Dashboard

The `dashboard` package serves the engine's summaries, jobs and schedules as HTML.
Operators can pause or resume queues and schedules, run a schedule now, and
cancel, retry or delete jobs. The dashboard calls the engine through a
`LocalClient`, so timeouts, error codes and failure logs are the same as for
other embedded callers, and job data never includes lease IDs. It holds no
queue policy: it offers the changes a job's state usually permits, and the
engine accepts or refuses each one. Core packages do not import it.

The handler leaves authentication to its caller and shows all queues. Hooks
in `dashboard.Options` let the application refuse changes, redact jobs and
supply titles for each request. Redaction happens before rendering. Hooks that
decide or label receive the stored job.

Changes need POST, a same-origin request according to the browser's headers,
and a token that matches a cookie. Both checks apply because a session cookie
or a cached password accompanies forms submitted by other sites. The token is
random per browser, so replicas share no secret. Pages contain no scripts or
inline styles, and the content security policy forbids them. Links and
redirects are relative, so the handler needs no knowledge of its mount path.

kiqd serves the dashboard at `/dashboard/` only when `--dashboard` is
`read-only` or `read-write`. It accepts HTTP Basic authentication with a
credential ID and its token, for credentials with the `admin` role and
unrestricted queue access. Scoped admins are refused because the pages show
global data. The API itself accepts only Bearer tokens. See the
[dashboard guide](dashboard.md) for mounting and options.

### Server shutdown and configuration

On SIGTERM kiqd stops maintenance and interrupts fetches through a separate
signal. In-flight mutations retain their request contexts while HTTP shutdown
drains for up to 15 seconds. At that deadline connections are closed. A
completion returns 204 only after storage succeeds; context and unexpected
backend failures return 503 `unavailable` when a response can still be sent.
A context error matching an interrupted request or the fetch shutdown signal
does not produce a backend-failure log. Unrelated backend errors and backend
timeouts while the request is still live remain visible in logs.
A transport error or lost response leaves the outcome uncertain under the
at-least-once contract; it may be safe to repeat the lease report, or the job
may be redelivered after lease expiry.

Omitting `--completed-retention`, `--dead-retention`, or `--args-limit` and
leaving its corresponding environment variable unset selects the documented
default. Explicit CLI/environment values for these settings must be positive;
zero does not mean default or disable retention. Malformed or explicitly empty
numeric `KIQ_*` values fail startup and name the variable (unless a valid CLI
value overrides them). Validation precedes storage initialization and maintenance.
For programmatic use, zero numeric `server.Config` fields select their defaults:
`ArgsLimit`, `ListBytes`, `CompletedRetention`, `DeadRetention`, `TickInterval`,
and `WorkerTTL`. Negative values for these fields are invalid.
`Config.Validate` returns an error, and `NewEngine` panics on invalid config.
This is distinct from request fields: omitted or zero enqueue `maxAttempts`
and `maxDeferrals`, fetch `leaseSeconds`, and list `limit` select defaults;
heartbeat `leaseSeconds` must always be explicit and nonzero. See the
[HTTP API](../api/http.md) for each field's range and zero meaning.

### Maintenance capacity

Each kiqd replica runs a tick at startup and then once a second by default.
Embedded servers can set `server.Config.TickInterval`. `Engine.Tick` leaves
`backend.Tick.Limit` at zero, selecting `backend.DefaultTickLimit` (1,000).
Neither setting has a kiqd command-line flag.

For tick intervals of one second or more, `Engine.Run` also evaluates
recurring jobs halfway between maintenance ticks, with its own limit of
1,000 schedules. This leaves room for jitter on one-second schedules at
the default cadence. Each evaluation checks the due index even when no
schedules are registered. Slow passes can still coalesce occurrences.
Callers driving `Engine.Tick` themselves should tick more frequently than
the shortest schedule.

Each step gets its own count limit per tick across all queues.

| Step | Records sharing one limit |
| --- | --- |
| Promote to `pending` | Due `scheduled`, `retrying`, and `deferred` jobs combined |
| Process lease expiry | `active` jobs at or past their deadlines |
| Prune finished jobs | `completed`, `cancelled`, and `dead` jobs past retention combined |
| Prune workers | Instances last seen before the presence cutoff |
| Remove receipts | Receipts older than the replay cutoff |
| Evaluate recurring jobs | Due unpaused schedules, each in a separate transition |

For one replica completing full batches on time, divide the limit by the
tick interval in seconds to estimate records per second for each step.
With no competing work, 2,500 small jobs becoming due just after a tick
need at least three more ticks to reach `pending`. That takes about three
seconds at the default cadence or six at a two-second interval. With 800
more jobs due per second and 1,000 promoted per second, only 200 slots per
second remain to drain a backlog. If arrivals keep exceeding capacity, the
backlog grows.

Slow or failed passes reduce throughput. Additional replicas can contribute
ticks but share the same storage. Redis shares 64 KiB of Lua scanning and
4 MiB of native hashing between promotion and expiry. For example, promoting
20 jobs with 1 MiB of stamped args each takes at least five ticks even
with no other work (see [Redis layout](#redis-layout)).
Backlogs delay dispatch, redelivery and physical cleanup. They never extend
a lease or make an operation before the replay cutoff valid.

### Authentication failure logging

Authentication failures (401) emit a warning through the configured standard
logger, sampled at most once per minute per HTTP handler (normally one per
kiqd process), shared across routes and peers. The first failure logs immediately;
failures during the interval or while a log write is in progress are omitted.
There is no per-peer state, suppression counter, background timer, or delayed
summary. This bounds logging work and memory even when callers rotate addresses;
these samples are not an audit trail or a count of all failures. Sampling
does not throttle requests or affect authentication or HTTP responses.

Warnings include only the matched route pattern and actual socket peer IP
(or `unknown` for an unparseable peer), never tokens, Authorization headers,
request URLs, or concrete paths containing lease credentials. Forwarded and
X-Forwarded-For headers are ignored: behind a proxy the peer is the proxy.
Authorization failures (403) and router errors are not authentication warnings.
Neither is a [dashboard](#dashboard) request without credentials, which
is how a browser learns to ask for them. Rejected dashboard credentials share
the handler's sample.
Configure proxy access logs separately to redact credentials too.

### HTTP routing errors

Matched API handlers return the JSON error envelope documented in the HTTP
API, including 404 `not_found` for missing jobs. Unmatched paths and unsupported
methods keep Go's `http.ServeMux` responses: plain-text 404 and 405 respectively,
with `Allow` on 405. These routing errors happen before route authentication
and have no JSON error code. Clients must classify them by HTTP status rather
than assuming every error body is JSON. Router path-cleaning redirects and
HEAD handling also follow `http.ServeMux`.

## Worker presence

A worker instance is identified by credential ID (local worker ID when
embedded) and the `instance` supplied
at fetch. Fetch records its queues, labels, and concurrency. Applied
heartbeats refresh that instance's last-seen time atomically with the lease
extension, without replacing its description. Each active lease preserves
the description recorded at claim, so a successful heartbeat restores presence after TTL
pruning, including queues, labels, and concurrency. Restoration occurs only
when no current description exists; active counts still come from current
active jobs. Busy workers therefore stay visible without fetching while all
their slots run long jobs. Stale and rejected heartbeats do not refresh
presence. Last-seen times never move backwards
when requests from different server replicas arrive out of order.

The engine supplies heartbeat times and the presence cutoff (five minutes
by default). Every maintenance tick removes up to its limit of records
strictly older than the cutoff, even without worker-list or metrics reads.
Redis selects and deletes those records in its atomic tick script; memory
uses an indexed last-seen heap under its lock. Refreshes update the same
index atomically, so cleanup cannot delete a worker already refreshed past
the cutoff. Backlogs drain over successive ticks. Listing filters by the
cutoff without deleting records, so stale instances disappear from the live
view immediately after the TTL even while cleanup catches up. A fresh fetch
or a successful heartbeat records a removed instance's description again. Leases claimed without a
recorded worker description cannot restore one.

The listed `active` count is calculated from jobs currently in the `active`
state for that credential and instance, rather than the worker's last
fetch report. Jobs with expired leases remain counted until maintenance
transitions them out of `active`, consistent with job state statistics.
Listing scans the active jobs to obtain a consistent count; Redis performs
that scan in the same presence script. Heartbeat refreshes only the
last-seen score and does not scan active jobs.

## Redis layout

All keys share a prefix, `{kiq}:` by default. The braces are a hash tag, so
every key maps to one Redis Cluster slot and the Lua scripts stay atomic.
Index times are Unix milliseconds. The backend contract accepts millisecond-aligned
instants from -9007199254740991 through 9007199254740991 Unix milliseconds,
so every supported millisecond is exactly representable as a Redis score.
This includes pre-epoch times and
Go's zero time. The engine supplies these timestamps; backends do not clamp
past times or choose run times. Equal index timestamps sort by job ID in
both memory and Redis. Finer precision and times outside this range are
outside the backend contract.

| Key | Type | Contents |
| --- | ---- | -------- |
| `job:<id>` | hash | Job fields, lease ID and holder, `workerDescription` (worker JSON saved at claim, if available, so a heartbeat can restore pruned presence), and the last lease report (`report`, `reportState`) |
| `state:<state>` | sorted set | Job IDs in each state, scored by run time (scheduled, pending, retrying, deferred), lease deadline (active), or finish time (finished) |
| `queue:<name>` | sorted set | Pending job IDs of one queue, scored by run time |
| `qstate:<state>:<name>` | sorted set | Job IDs of one queue in another state, scored like `state:<state>` |
| `ready:<sig>:<name>` | sorted set | Pending job IDs of one queue with one requirement set, scored by run time; `sig` is the SHA-1 of the `requires` JSON, or `-` for none |
| `heads:<name>` | sorted set | One member per requirement set of a queue, `<encoded run time>:<id>:<sig>` for its oldest pending job, all scored 0 so they sort by run time, then ID; time is a sign digit (`0` negative, `1` nonnegative) plus 16 digits (9007199254740991 + time for negatives, time otherwise) |
| `queues` | set | Every queue name seen, including paused ones |
| `paused` | hash | Paused queue names mapped to the time each was paused |
| `schedules` | hash | Name to schedule summary, version and evaluation time as JSON with UTC timestamps |
| `schedule:templates` | hash | Name to encoded job request, kept separate so listing reads no payloads |
| `schedule:due` | sorted set | Unpaused names scored by next run in Unix milliseconds |
| `unique:<key>` | string | ID of the unfinished job holding the key; a lookup checks that job still holds it |
| `stat:processed`, `stat:failed`, `stat:deferred` | string | Lifetime counters |
| `workers`, `workers:seen` | hash, sorted set | Latest worker descriptions and last-seen times |
| `receipt:<operation>:<id>` | string | Immutable enqueue, claim or schedule creation response, or a `rewind` continuation keyed by claim identity, call number and starting position |
| `receipts` | sorted set | Receipt identities scored by original operation time |
| `replay:before` | string | Monotonic operation-time cutoff, retained after receipt cleanup |
| `tick:after` | hash | Per-state job ID to resume after when a legacy payload changed repeatedly during validation |
| `tick:next` | string | Next due-state group to inspect after a maintenance pass exhausted its validation budget |
| `quarantine` | hash | Damaged job IDs mapped to a diagnostic reason; raw hashes retained for operator inspection |
| `indexmeta:<id>` | hash | Immutable queue and requirement signature used to detach indexes independently of mutable job fields |
| `layout` | string | Index layout version, `4` |

Each transition (enqueue, claim, heartbeat, complete, fail, defer, cancel,
retry, delete, tick, pause, resume), the unique-key lookup, and each
[summary](#summary-snapshots) run atomically in Lua. Claims may use multiple bounded calls; replicas sharing Redis stay consistent.
A claim walks a queue's `heads` in order and takes the first job whose
requirements the labels satisfy: the queue's oldest matching job, inspecting
one entry per distinct requirement set rather than per job, so incompatible
jobs ahead of it cost nothing however many share a set. One script call
inspects at most 200 entries and charges the stored JSON sizes before loading
each job. A claim that exhausts either budget continues in another call after
its last fully inspected head, unless a repair exposed an earlier head.
A job that becomes ready before
the cursor during such a claim is found by the next one. Every call skips
queues present in `paused`, including the queue it continues in, without
reading their indexes. Many distinct
requirement sets per queue make claims proportionally slower; prefer queues
for coarse routing.

Claims and ticks each budget 64 KiB of Lua JSON scanning and 4 MiB of
native hashing per invocation. The encoded requirements, progress, last
error, and last deferral together must fit in 64 KiB. Normal engine-generated metadata fits even with fully
escaped messages. Larger stored metadata is quarantined based on its length
before the script loads it. At enqueue, the backend syntax-checks args larger
than 64 bytes in Go and stores their SHA-1 in `argsSHA1`. This threshold lets
1,000 small payloads fit the Lua budget before accounting for metadata.
Redis charges stamped args to the native budget and checks their current
bytes against the stamp. A stamp with missing or empty args means the
payload was lost. Claims and maintenance quarantine that job. Older jobs
without a stamp can still omit args. Unstamped args use the Lua
budget if the record fits within 64 KiB. Otherwise they use the native
budget. On the native path a missing or mismatched stamp returns the args
to Go for validation. The continuation rechecks the digest
of the exact bytes Go inspected. A single record larger than a budget is
processed alone, so increasing `--args-limit` also increases the maximum
cost of hashing and returning one job.

A tick shares these budgets across scheduled, retrying, deferred and active
jobs. When validation work or the promotion count reaches its limit with
work deferred, the next tick starts one group later in that four-group
cycle. Each group gets the first turn within four contended ticks, with
the full validation budgets available. Scans normally start at the oldest
due job in a group. With only stamped jobs and little metadata, the native
budget allows 102 jobs of 40 KiB or four jobs of 1 MiB per tick. Redis
selects at most 1,000 candidates per group even if a backend caller sets
a higher `Tick.Limit`. Either byte budget or the [count limit](#maintenance-capacity)
can end a batch earlier. For example, two unstamped legacy jobs with
40 KiB of args each need separate ticks. A tick requests at most two
external payload checks.
If a verdict is still stale on the final pass, the record stays in place while
the tick commits other verified work. Redis rotates the starting group and
records the changing job's ID. The next scan of that group starts with its
successor, even when the limit is one. If there is no due successor, the scan
starts at the oldest job. After the group gets its turn, the older job can
be checked again. A claim keeps the Go validation result across script
budget suspensions and rechecks the current bytes before using it. If the
bytes change across two checks, the claim moves past that head and revisits
it on a later poll.
Tick applies the selected transitions, retention, worker cleanup
and replay cutoff together in one mutating script call.

Memory maintains sorted state and per-queue slices under its lock: reads
copy only the requested page, while mutations pay linear insertion/removal
cost in the affected indexes. Redis list requests page by offset through
`state:<state>`, or through the queue's own index when filtered by queue, so a page reads only its own jobs.

The engine gives each list request a budget, 16 MiB by default, that limits
what a page loads and what it returns. The backend charges a job for its args
and variable-length metadata as stored, plus 512 bytes for its other fields,
and ends the page before loading the first job that would exceed the budget.
Memory does this before copying the job under its lock. Redis runs one script
that reads at most limit + 1 index entries and the stored field lengths, then
kiqd fetches the hashes of the selected jobs only. A page always holds at
least one job when any remains, so a job larger than the budget is listed
alone. The engine then measures the jobs' JSON, because escaping can enlarge
args up to sixfold; if that exceeds the budget it asks again for only the
jobs that fit. Pages therefore stay within the Go client's 64 MiB response
limit, and listing up to 500 jobs of 1 MiB allocates tens of MiB in kiqd
rather than the full page.

A cursor is the offset after the last index entry a page consumed. A job
that did not fit is not consumed and starts the next page. Redis entries left
by out-of-band changes, whose job is missing or in another state or queue, are consumed
without being charged; if nothing else was found, the list continues with
another bounded script call rather than returning an empty page with a cursor.
Both backends accept nonnegative signed 64-bit offset cursors. Offsets past
the current end, including the maximum signed 64-bit value, return an empty
terminal page; negative, malformed, or overflowing cursors are invalid.

On its first read or write of stored data, kiqd checks the `layout` marker.
It upgrades unversioned storage (an absent marker) and layouts 1, 2, and 3
in incremental, idempotent steps. An unknown marker, including an empty
string or a newer version, causes the operation to fail before any migration
or data writes. Layout 4 first walks the
`queues` set with `SSCAN`, then each queue's state indexes with `ZSCAN`,
recording immutable queue provenance from actual index membership. This
recovers an original queue even if an older job hash already has a missing
or changed `queue`; it also removes queue entries left by an older quarantine.
It then rebuilds per-queue and requirement indexes from `state:<state>`,
using recovered provenance before falling back to intact legacy job fields.
Both scans recheck membership and remove entries whose job hash is missing
or in another state. This repairs queue counts before the first summary,
even on layouts without requirement heads or stored queue provenance.
Legacy pending requirement entries encountered by claims supply their actual
signature for cleanup even if the hash's `requires` was changed.

Scan count 500 is a Redis work hint. The migrator consumes each returned
page in groups of at most 500 IDs and budgets 64 KiB of requirement data
per script. It checks current index membership and score inside the script
before writing. If a job's stored requirements alone exceed 64 KiB, the
migrator quarantines it by length and preserves the original bytes for inspection.
If its original requirement signature is unknown, the next claim to encounter
its ready entry removes it using the signature in the queue head.
Callers waiting for another migration on the same backend can cancel
their wait without stopping that migration. Initialization can require many
bounded calls. Steady-state transitions and quarantine never scan queues
or the keyspace. A shared guard runs migration before every
normal script entry point, including enqueue, heartbeat, reports, cancel,
retry, and delete, before any transition writes. Only the migration scripts
bypass it. This preserves legacy queue membership until provenance recovery
finishes. Queue summaries and metrics wait for migration to finish before
reading queue counts and latency. Subsequent calls use an in-process atomic ready flag. State scans
visit every job that stayed in its state despite concurrent removals. New transitions maintain provenance and
indexes atomically. Only after every scan finishes is layout 4 published;
replicas may migrate concurrently and interrupted migrations safely restart.
Layout 4 retains layout 3's signed head timestamps. Stop all older replicas
before upgrading. Older writers omit provenance, and replicas older than
layout 3 use incompatible head timestamps. To roll back to an older layout,
stop kiqd and restore a compatible pre-upgrade backup before starting the old
binary. Changing the marker does not convert the data. Jobs whose
queue indexes and queue hash field were both lost before upgrade need
operator recovery; their original queue cannot be reconstructed. Provenance
itself and unrelated index membership are assumed intact after migration.

Run Redis with AOF persistence (`appendfsync everysec` or stricter); kiqd
acknowledges an enqueue once Redis has applied it. Valkey and other servers
that implement Lua scripting with `cjson` and `redis.sha1hex` also work.

Run Redis with `maxmemory-policy noeviction` (or no memory limit): an
evicted key loses a job or leaves an index entry pointing at nothing. Such
orphans, also left by deleting keys by hand, do not stop kiqd: claims discard
malformed head members within the same inspection budget before building
job keys. Claims, promotion, lease expiry, and retention pruning repair an
index entry whose job hash is missing or in another state, and carry on
without counting a transition. The repair removes the job from the global,
per-queue, and requirement indexes of every state except its actual one, so
pending counts, queue latency, and filtered lists recover with it. This
cleanup preserves the hash and memberships of the actual state.
The job's queue comes from `indexmeta`, which
is deleted along with the last entries of a missing job. Pruning and explicit
deletion also delete `indexmeta`, so they first clear the global and per-queue
indexes of every state and the recorded requirement set, even if its queue
entry is already gone.

Repair starts from an entry that a claim or tick reaches: a pending job at the
head of its requirement set, a due or expired job in `state:<state>`, or a
finished one past its retention. Stale entries therefore stay visible until
then, for example in a paused queue. If both the hash and `indexmeta` are gone,
a claim still knows the queue from the head it inspected, but a tick can only
clean the global indexes. An entry for a missing job that remains in a
per-queue index alone is not found, since steady-state operations never scan
queues; remove it by hand.

Claims also clean stale pending entries reached through a layout 2 head
that survived migration. Maintenance uses the scores left in the pending
indexes to remove stale requirement heads. A head can outlive all three index
entries. Claims check a current-format head against the first member of
the requirement set. If it points to a valid pending job missing from that set, the claim
restores its membership at the job's `runAt` and checks the order again.
This keeps the job reachable without letting an old head put a requeued
job ahead of older waiting work. Layout 2 relies on migration to rebuild
current-format heads from `state:pending`. A legacy head alone cannot
recover a pending job missing from that index.

After a stale or damaged requirement head is removed, claims reconsider its
replacement in the queue's global head order, so it cannot jump ahead of an
older eligible job in another requirement set or be skipped by the cached
batch. If the head did not represent the oldest job of its set, the
replacement can sort before heads the claim has already passed, including by
job ID at the same run time. The claim then moves back to the replacement and
walks on from there, so it still leases the oldest eligible job. Each rewind
exposes a head that was missing from `heads`, so undamaged queues never
rewind and a set normally causes at most one. Repairs and heads inspected
again consume the same inspection budget, and continuations resume before any
replacement not yet inspected. A continuation that moved behind the position
its call started from is stored as a receipt: when its reply is lost, the
repeated call no longer finds the repaired head and must return the same
position. Its ID adds the call number and starting position to the lease ID.
Other continuations need none, because a repeat finds the same heads.

A unique-key mapping to a missing, finished,
or differently keyed job counts as free. A missing hash still means the job
itself is lost. Redis script errors do not roll back writes already made by
that script; malformed heads are therefore removed without raising a script
error.

Claims and maintenance validate present job fields before transition writes.
Redis counters must use canonical decimal integers. In particular, Redis
cannot increment `-0`. An active job must have a positive attempt number,
and jobs being promoted or claimed must have an attempt left. If these
checks fail, Redis quarantines the job and releases its unique key.
Stored error, progress, and deferral objects are checked from their original
JSON tokens before cjson can erase integer syntax or duplicate keys.
All JSON string paths, including object names, requirement strings, and
nested args, reject unescaped bytes below 0x20. Escaped controls remain
valid; backslash escapes are consumed as units so they cannot hide a raw
control byte or incorrectly close a string. Integer fields require decimal
integer tokens within the exact signed 53-bit range;
exponents, decimal fractions, and values outside that range are quarantined.
Escaped field names are decoded before schema lookup, struct names compare
without ASCII case, and duplicate names or unknown metadata fields are
conservatively quarantined. Every occurrence is checked, so a later duplicate
cannot hide a Go decoder error in an earlier value. Requirements similarly
reject duplicate keys and non-string values. Normal engine-produced fields
use this supported schema. The stored JSON is not re-encoded or rounded.
Args remain opaque JSON whose complete syntax the engine validates with
Go's `encoding/json`. Redis never value-decodes args or imposes cjson's
nesting, numeric magnitude, or Unicode decoding restrictions. For args within
the Lua scanning budget the corruption check scans string bytes and escapes without
recursion or numeric conversion. Other structural or numeric damage to
these smaller args requires operator recovery. Larger args are checked with
Go's complete JSON syntax validator.
Malformed requirement JSON, missing or invalid attempt budgets, and invalid
numeric or schema-specific metadata detach the damaged job from work indexes and
record its ID in `quarantine`. No lease, delivery counter, or retry is produced;
the raw hash remains for operator inspection. Its unique mapping is released.
Claims also remove the inspected requirement entry if the hash was edited to
a different requirement set. Each quarantine consumes one inspection slot,
so healthy jobs behind corruption remain reachable through bounded calls or
successive ticks. This is recovery from damaged storage, outside normal job
semantics. Ordinary cancellation, manual retry and live lease mutations
reject quarantined records with `unavailable`. Retention detaches any
remaining index entries and preserves the raw hash and quarantine
reason. Explicit deletion of a finished job removes both. For a quarantined
nonterminal job, restore from a trusted source or remove and re-enqueue the
damaged job after inspection. Do not reinsert it into indexes without repairing its
fields and removing its quarantine marker. Arbitrary wrong Redis key types
and unrelated index corruption are not automatically repaired.

After checking for a replay, Redis validates the stored attempt number for
both failure and deferral reports. Failures also require a valid attempt
limit. Deferrals require a valid deferral limit and a count that can be
incremented within the exact integer range. A missing or invalid field
returns `unavailable` before any writes, even if the damage occurred after
the engine read the job. The active indexes remain intact for lease expiry.

### Diagnosing quarantined jobs

kiqd reports how many records are in `quarantine`, as `quarantined` in
`GET /v1/stats` and `kiq stats`, and as the gauge `kiq_quarantined_jobs` in
`/metrics`. Claims, maintenance, and layout upgrades all add to the same hash,
so the count covers every path and survives kiqd restarts. Alert when it is
above zero. Every replica using the same Redis prefix observes the same
quarantine. Use `max` across those replicas to avoid double counting.

The gauge counts markers in the quarantine hash. Reading it takes one
constant-time lookup and never loads a job. Removing a raw job hash by hand
leaves the marker counted. A job that enters and leaves quarantine between
scrapes can go unnoticed.

Claims check pending jobs and maintenance checks jobs due for promotion
or lease expiry. Layout upgrades can also quarantine oversized requirements.
After migration, reads and retention do not add records to quarantine.
Preserve evidence promptly because retention can delete an unmarked
finished job on schedule.

**A zero gauge does not rule out damage.** Pause the affected queue to
stop new claims while investigating. Existing leases can still expire.

- **A job disappears from lists.** If the stored `state` is missing or
  unrecognized, a claim or maintenance pass that encounters the job treats
  its index entries as stale. It removes them without logging an error or
  setting a quarantine marker. Neither a state index nor the quarantine
  scan below will locate the detached job. Use the ID from the enqueue
  response or application records to inspect the job hash directly. Without
  an ID, a storage operator can scan `{kiq}:job:*` on a protected snapshot
  and check just the `state` fields. A missing field allows unique key
  reuse. An unrecognized value can keep the key occupied and cause
  another enqueue to return the damaged job with `created: false`.
- **Fetches fail while attempts increase.** The Lua string checks on small,
  unstamped `args` can miss a truncated JSON object. The claim can issue a
  lease before kiqd fails to encode the response. A damaged `type` can
  instead produce HTTP 200 with a job the Go client rejects. In either
  case, repeated lease expiries can exhaust the attempt budget and leave
  the job dead without a quarantine marker.

The count carries no job ID, queue, or reason. A damaged record's own fields
cannot be trusted to attribute it to a queue, so the count requires
unrestricted queue access. To inspect a known ID over HTTP, see the
[HTTP API](../api/http.md#quarantined-jobs). One sign is a job that `GET`
keeps showing as `pending` or `active` while the list for that state and
queue omits it. Presence in a list cannot rule out quarantine. For example,
an older server could leave a quarantined job in the cancelled indexes.
It can contribute to both counts and appear in the cancelled list until
retention removes the stale entries while preserving the record.
A cancel or retry rejected by the quarantine check logs
`KIQ quarantined`. A failed read can log the name of a malformed field.
Use read-only checks for diagnosis.

Only a storage operator should inspect Redis. Keep remote workers and
producers on the HTTP API. With the default prefix, use these read-only
commands to inspect marked jobs or check a known ID directly.

```sh
redis-cli HSCAN '{kiq}:quarantine' 0       # IDs and reasons; repeat with the returned cursor until it is 0
redis-cli HMGET '{kiq}:job:<id>' state queue type createdAt runAt attempt maxAttempts deferrals maxDeferrals timeoutSeconds
redis-cli HMGET '{kiq}:indexmeta:<id>' queue sig    # the original queue and requirement signature
```

If a list fails and the quarantine scan does not identify the job, use
the failing state and queue to inspect small ranges of the corresponding
index. For example, for the first 20 dead jobs use one of these commands.

```sh
redis-cli ZRANGE '{kiq}:state:dead' 0 19
redis-cli ZRANGE '{kiq}:qstate:dead:<queue>' 0 19
```

For a later page, start at its request cursor (a zero-based offset).
For pending jobs in a single queue, use `{kiq}:queue:<queue>`.
Check each candidate with an authorized `GET /v1/jobs/{id}`. For a failed
single-job read, use the requested ID directly. If necessary, inspect the
next range. Concurrent changes can shift offsets, so use a protected
snapshot if the page keeps changing.

- A Redis decode error names the first field that failed to decode.
- A list can return 503 and log `cannot encode job for list` while measuring
  the page. A single-job read or fetch can return 503 with no error log
  when the response cannot be encoded. In either case, check for malformed
  JSON in `args` and timestamps outside the four-digit UTC year range.
  Validate a protected copy locally without printing payloads.

Read only the fields needed for diagnosis. Keep the `leaseId` credential
and application data such as `args`, `uniqueKey` and messages out of tickets
and chat. Compare the fields with the rules above and preserve a protected
copy of the record before changing anything. Check for manual edits, partial
restores and eviction.
Set `maxmemory-policy` to `noeviction`.

Before re-enqueuing, reconcile any side effects and fence work that may
still be running. For a detached job with a damaged state, check whether
its unique mapping still points to it before retiring the record. Never
remove a mapping that now belongs to a replacement.

For a quarantined job, Redis releases the unique key, so another producer
may already have enqueued a replacement. An unrestricted admin can delete a
terminal record with `kiq delete`. For an unfinished quarantined job that
command returns `not_terminal`. If retiring it after inspection, the Redis operator
must stop writers, verify the record is detached from all work indexes,
and remove `job:<id>`, `indexmeta:<id>` and the ID's `quarantine` entry
together. Preserve replay receipts and the cutoff. The gauge drops when
the quarantine entry is gone.

### Topology

`kiqd` connects with `--redis-url` to a single Redis or Valkey endpoint
(`redis://` or `rediss://`); it has no Sentinel or Cluster discovery. The
`redisbackend.New` constructor accepts any go-redis `UniversalClient`, so a
program embedding the engine may pass a failover or cluster client. The key
layout is designed for Cluster: every key, and every key a script touches,
starts with the prefix, and the default prefix `{kiq}:` is a hash tag that
puts them all in one slot. A custom prefix (`--redis-prefix` or `Options.Prefix`)
must also contain a hash tag to be used with Cluster. The test suite runs against a single Redis node
only; Cluster and Sentinel deployments are not tested.

`redisbackend.Open` enables go-redis context-aware socket deadlines, so a
request deadline also bounds reads and writes on an existing connection.
Clients passed to `redisbackend.New` retain their configuration: enable
`ContextTimeoutEnabled` and configure finite transport timeouts. Context
cancellation alone does not interrupt an already-blocked socket read; use a
deadline to bound it. A timeout or lost reply still leaves a mutation's
outcome uncertain under the report replay and at-least-once rules above.
Malformed Redis URLs return a configuration error that omits the parser's
diagnostic and error chain, which can contain credentials.

## Adding a backend

Implement `backend.Backend` and run `backendtest.Run` against it. Backends
receive every time, ID, deadline, and retry decision from the engine and must
apply each method atomically with respect to every other caller sharing the
storage. `Heartbeat` returns `kiq.HeartbeatResponse` so a stale caller
receives the effective deadline and cancellation flag without a separate
read. Keep database access inside the backend so both embedded and HTTP
clients use the same engine policy.

## Example media processing integration

A media application can store requests and results in its own database and
use the queue for dispatch. The application might allow five processing
attempts, each with a separate ID to fence stale results. A job can also
lose a lease before processing starts, so give the queue its own delivery
budget. For example, set `maxAttempts` to 10 and use the default
`maxDeferrals` to bound the time spent waiting for the application.

### Dispatch

Use one queue per profile, such as `media.probe-v1` or
`media.video-h264-720p-v1`. Workers subscribe to profiles they support.
Use `requires` to further restrict work to a host class.

After committing a request, enqueue a `media.process` job with args
`{"requestId":"…"}` and unique key `media:processing:<requestId>`. Obtain
credentials and temporary URLs at execution time. Keep them out of job args.

A periodic reconciliation task can enqueue pending requests again and
recover requests with stale attempt heartbeats. While a job is unfinished,
the unique key returns that same job. Once it finishes, a new enqueue gets
a fresh delivery budget. The application still controls how many processing
attempts may start across those jobs.

### Handling a delivery

1. Read the request through the application API. If it already succeeded,
   permanently failed or was purged, return nil. This also handles a lost
   completion response followed by redelivery.
2. Ask the application to start an attempt. If another attempt is still
   active, return `worker.Defer("attempt_active", 30*time.Second, err)`.
   For transport errors or HTTP 5xx responses, use
   `worker.Defer("upstream_unavailable", time.Minute, err)`. Both outcomes
   consume the deferral budget without spending a delivery attempt.
3. Send attempt heartbeats to the application while the worker runtime
   renews its queue lease. With a 60-second lease and a two-minute attempt
   timeout, a replacement worker may need to defer until the previous
   attempt expires.
4. Commit results using the attempt ID. Return nil on success, `worker.Retry`
   for retryable failures, and `worker.Permanent` for terminal failures,
   stale attempts or an exhausted application budget.

On purge or reprocessing, find the job by unique key and cancel it. A running
worker learns of cancellation on its next heartbeat. The application must
still reject stale results. The job holds its key until the worker settles
the cancellation or the lease expires. Reconciliation can then enqueue a
replacement if processing is still needed.

## Not yet built

- Job dependencies and batches, rate limits.
- Resource-weighted concurrency (GPU slots, disk budgets) in the worker;
  workers can reserve disk space themselves.
- Pushing wake-ups across kiqd replicas; a replica notices jobs enqueued
  through another within a second through polling.
