# GoQueueKiq

A Sidekiq-style background job system for Go, with support for long-running
jobs such as media processing.

- **kiqd** keeps jobs in Redis and serves an authenticated HTTP API. Workers
  and producers never touch Redis, so external workers (including Windows
  hosts) need only outbound HTTPS.
- **worker** runs typed Go handlers with bounded concurrency, leases and
  heartbeats, progress reporting, cancellation, timeouts, and graceful
  shutdown.
- From Sidekiq: queues with weights, JSON job args, retries with backoff, a
  dead set, scheduled jobs, and middleware. Added: lease fencing for
  hour-long jobs, idempotent enqueueing by unique key, cancellation of
  running jobs, bounded deferral when an upstream is not ready, capability
  routing by worker labels, and scoped credentials.
- Storage sits behind a [backend interface](backend/backend.go) with a
  conformance suite; Redis is primary and an in-memory backend serves tests.

Read the [design](docs/design.md) for semantics and the
[HTTP API](api/http.md) for the contract.

## Installation

GoQueueKiq requires Go 1.25 or newer. Alpha APIs and behavior can change.
See [source and module access](docs/releases.md#source-and-module-access)
to add the Go client and worker to your project or
[build a local image](docs/releases.md#local-container-image) for kiqd.

## Quick start

Use Git, Make, Go 1.25+ and three POSIX shell terminals. While the repository is
private, configure your Git credential helper for GitHub read access.

```sh
git clone https://github.com/bigpod98/GoQueueKiq.git
cd GoQueueKiq
```

Run each session from the checkout root. This example needs no Redis.

**Terminal 1** — Start the in-memory server and wait for `kiqd listening`.

```sh
make dev-kiqd
```

Each start generates a new admin token in `.kiq-dev/token` and stores its
hash in `.kiq-dev/credentials.json`. Both files are private to your user.
The server listens only on `127.0.0.1:7480`, even if `KIQ_LISTEN` is set.
Use this setup only for local development.

**Terminal 2** — Start the worker and leave it running.

```sh
export KIQ_URL=http://127.0.0.1:7480
KIQ_TOKEN=$(cat .kiq-dev/token)
export KIQ_TOKEN
KIQ_ALLOW_HTTP=1 go run ./examples/worker
```

**Terminal 3** — Enqueue a job and check for completion.

```sh
export KIQ_URL=http://127.0.0.1:7480
KIQ_TOKEN=$(cat .kiq-dev/token)
export KIQ_TOKEN
go run ./cmd/kiq enqueue --allow-insecure-http --queue default --type example.sleep --args '{"seconds": 5}'
sleep 6
go run ./cmd/kiq list --allow-insecure-http --state completed
```

Look for the same job ID with `"state": "completed"`. Repeat the list command
if needed. Press Ctrl+C in terminal 2, then terminal 1. Stopping kiqd clears
all in-memory jobs. Make removes the session files on exit. Run
`unset KIQ_URL KIQ_TOKEN` in terminals 2 and 3. Read the new token in both
terminals after restarting the server.

If an interrupted session left `.kiq-dev` behind, first confirm the old
server has stopped. Remove the two files and the empty directory before
starting again. The launcher refuses to overwrite an existing session.

## Writing a worker

```go
c, err := client.New("https://kiq.example.com", os.Getenv("KIQ_TOKEN"), client.Options{})
w, err := worker.New(worker.Options{
	Client:      c,
	Queues:      []worker.Queue{{Name: "critical", Weight: 3}, {Name: "default", Weight: 1}},
	Labels:      map[string]string{"encoder": "nvenc"},
	Concurrency: 2,
})
worker.Handle(w, "media.preview", func(ctx context.Context, job *worker.Job, args PreviewArgs) error {
	job.Progress(0.5, "encoding")
	if unsupported {
		return worker.Permanent("unsupported_input", err) // never retried
	}
	if upstreamBusy {
		return worker.Defer("attempt_active", time.Minute, err) // hand back; the attempt is not consumed
	}
	return err // nil completes; other errors retry with backoff
})
err = w.Run(ctx) // until ctx ends; then drains running jobs
```

Handlers must be idempotent: delivery is at least once. The handler's
context is cancelled on cancellation, lost lease, timeout, or shutdown;
`context.Cause(ctx)` says which. For high-latency connections and Windows
workers, see [lease sizing](docs/design.md#sizing-leases-for-external-workers).

## Enqueueing

```go
response, err := c.EnqueueJSON(ctx, "media.preview", "media.preview", PreviewArgs{AssetID: id},
	kiq.EnqueueRequest{UniqueKey: "preview:" + id, MaxAttempts: 5})
```

## Running kiqd

```sh
kiq token                               # prints a token and its hash
kiqd --credentials credentials.json     # with KIQ_REDIS_URL=redis://…
```

Options and their environment variables are in
[`configs/kiqd.env.example`](configs/kiqd.env.example) and `kiqd --help`.
Run Redis with AOF persistence and `maxmemory-policy noeviction`. Several kiqd
replicas may share one Redis; see [the design](docs/design.md#topology) for
which topologies kiqd and the library support.
The container image (`make image`) runs kiqd as an unprivileged user on port
7480 and includes the `kiq` CLI.

## Pausing a queue for maintenance

An admin credential can pause one queue cluster-wide: no kiqd replica leases
its jobs until it is resumed, while running jobs finish normally and
producers keep enqueueing. The pause is stored in Redis, so it survives
kiqd restarts.

```sh
export KIQ_URL=https://kiq.example.com KIQ_TOKEN=…   # an admin token
kiq pause media.video-h264-720p-v1              # stop new claims; safe to repeat
kiq list --state active --queue media.video-h264-720p-v1   # repeat until no jobs remain
# … perform the maintenance …
kiq resume media.video-h264-720p-v1             # waiting jobs are claimed oldest first
kiq queue media.video-h264-720p-v1              # shows "paused" and the pending count
```

`kiq queues` and `kiq_queue_paused{queue}` in `/metrics` show every paused
queue. Admin credentials restricted to some queues can pause only those.
The Go client offers the same operations as `PauseQueue`, `ResumeQueue`,
and `Queue`.

## Development

```sh
make check        # gofmt, vet, race-enabled tests, Linux and Windows builds
make test-redis   # everything, including the Redis conformance suite, against disposable Redis
```

See [the CI guide](docs/ci.md) for prerequisites, offline tests and image checks.

The only direct third-party dependency is
[go-redis](https://github.com/redis/go-redis) v9.22 (Redis Inc.), pinned below
v9.23 because that release requires Go 1.26.

## License

GoQueueKiq is licensed under the [MIT License](LICENSE).
