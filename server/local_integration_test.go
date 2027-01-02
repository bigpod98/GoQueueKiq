package server_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/bigpod98/GoQueueKiq/worker"
)

const localWorkerID = "embedded"

// integrationClient checks that both clients implement the same public operations.
type integrationClient interface {
	worker.Client
	Enqueue(ctx context.Context, request kiq.EnqueueRequest) (kiq.EnqueueResponse, error)
	EnqueueJSON(ctx context.Context, queue, jobType string, args any, options kiq.EnqueueRequest) (kiq.EnqueueResponse, error)
	Get(ctx context.Context, id string) (kiq.Job, error)
	GetByUniqueKey(ctx context.Context, key string) (kiq.Job, error)
	Cancel(ctx context.Context, id string) (kiq.Job, error)
	List(ctx context.Context, options client.ListOptions) (kiq.JobList, error)
	Retry(ctx context.Context, id string) (kiq.Job, error)
	Delete(ctx context.Context, id string) error
	RegisterSchedule(ctx context.Context, req kiq.ScheduleRequest) (kiq.Schedule, error)
	Schedules(ctx context.Context) ([]kiq.Schedule, error)
	PauseSchedule(ctx context.Context, name string) (kiq.Schedule, error)
	ResumeSchedule(ctx context.Context, name string) (kiq.Schedule, error)
	RunSchedule(ctx context.Context, name string) (kiq.Schedule, error)
	RemoveSchedule(ctx context.Context, name string) error
	Queues(ctx context.Context) ([]kiq.QueueStats, error)
	Queue(ctx context.Context, name string) (kiq.QueueStats, error)
	PauseQueue(ctx context.Context, name string) (kiq.QueueStats, error)
	ResumeQueue(ctx context.Context, name string) (kiq.QueueStats, error)
	Stats(ctx context.Context) (kiq.Stats, error)
	Workers(ctx context.Context) ([]kiq.WorkerInfo, error)
}

// eachLocalBackend runs an in-process scenario on every backend. Memory needs
// no sockets, so it runs on synctest's virtual clock and its delays cost no
// real time. Redis runs the same scenario in real time.
func eachLocalBackend(t *testing.T, scenario func(*testing.T, backend.Backend)) {
	t.Run("memory", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { scenario(t, memory.New()) })
	})
	t.Run("redis", func(t *testing.T) {
		t.Parallel()
		storage, _ := sharedBackends(t, "redis")
		scenario(t, storage)
	})
}

// integrationEngine returns an engine whose maintenance runs until the test
// ends.
func integrationEngine(t *testing.T, storage backend.Backend) *server.Engine {
	t.Helper()
	engine := server.NewEngine(server.Config{Backend: storage, TickInterval: 20 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { engine.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return engine
}

func localIntegrationClient(t *testing.T, engine *server.Engine, workerID string) integrationClient {
	t.Helper()
	c, err := server.NewLocalClient(engine, workerID)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// remoteIntegrationClient serves engine over HTTP. Its worker ID is "test",
// the credential ID from regressionCredentials.
func remoteIntegrationClient(t *testing.T, engine *server.Engine) integrationClient {
	t.Helper()
	credentials, token := regressionCredentials(t, "admin", false)
	httpServer := httptest.NewServer(server.NewHandler(engine, credentials, nil))
	t.Cleanup(httpServer.Close)
	c, err := client.New(httpServer.URL, token, client.Options{AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type integrationWorker struct {
	stop context.CancelFunc // ends Run's context without waiting
	done chan struct{}
	err  error // Run's result, set before done closes
}

// startIntegrationWorker runs a worker on the default queue with the shortest
// lease. The test's cleanup stops it if the test has not.
func startIntegrationWorker(t *testing.T, c worker.Client, options worker.Options, register func(*worker.Worker)) *integrationWorker {
	t.Helper()
	options.Client = c
	options.Queues = []worker.Queue{{Name: "default"}}
	options.LeaseSeconds = kiq.MinLeaseSeconds
	w, err := worker.New(options)
	if err != nil {
		t.Fatal(err)
	}
	register(w)
	ctx, cancel := context.WithCancel(context.Background())
	running := &integrationWorker{stop: cancel, done: make(chan struct{})}
	go func() { running.err = w.Run(ctx); close(running.done) }()
	t.Cleanup(func() { cancel(); <-running.done })
	return running
}

func (w *integrationWorker) awaitStopped(t *testing.T) {
	t.Helper()
	awaitSignal(t, w.done, "worker to stop")
	if w.err != nil {
		t.Fatalf("Run after a graceful stop: %v", w.err)
	}
}

// gate is a handler for a single delivery that signals its start, then runs
// until released. It returns nil once released, even if the job has been
// cancelled, unless the worker has already told it to stop.
type gate struct{ started, release chan struct{} }

func newGate() gate { return gate{make(chan struct{}), make(chan struct{})} }

func (g gate) handle(ctx context.Context, _ *worker.Job) error {
	close(g.started)
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func awaitSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for the %s", what)
	}
}

func awaitJob(t *testing.T, c integrationClient, id, what string, ready func(kiq.Job) bool) kiq.Job {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		job, err := c.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if ready(job) {
			return job
		}
		if time.Now().After(deadline) {
			t.Fatalf("job never became %s: %+v, last error %+v", what, job, job.LastError)
		}
	}
}

func awaitState(t *testing.T, c integrationClient, id string, state kiq.State) kiq.Job {
	t.Helper()
	return awaitJob(t, c, id, string(state), func(job kiq.Job) bool { return job.State == state })
}

func awaitWorkerListed(t *testing.T, c integrationClient, workerID string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		workers, err := c.Workers(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(workers) == 1 && workers[0].WorkerID == workerID {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker %q never listed: %+v", workerID, workers)
		}
	}
}

func enqueueIntegration(t *testing.T, c integrationClient, jobType string, args any, options kiq.EnqueueRequest) kiq.Job {
	t.Helper()
	response, err := c.EnqueueJSON(context.Background(), "default", jobType, args, options)
	if err != nil || !response.Created {
		t.Fatalf("enqueue %s: %+v %v", jobType, response, err)
	}
	return response.Job
}

func checkAttemptCounters(t *testing.T, c integrationClient, processed, failed, deferred int64) {
	t.Helper()
	stats, err := c.Stats(context.Background())
	if err != nil || stats.Processed != processed || stats.Failed != failed || stats.Deferred != deferred {
		t.Fatalf("stats: %+v %v, want processed %d, failed %d, deferred %d", stats, err, processed, failed, deferred)
	}
}

// TestLocalIntegrationDelayedJobs checks that the engine's own maintenance
// loop promotes scheduled, retrying, and deferred jobs to an embedded worker.
func TestLocalIntegrationDelayedJobs(t *testing.T) {
	eachLocalBackend(t, func(t *testing.T, storage backend.Backend) {
		c := localIntegrationClient(t, integrationEngine(t, storage), localWorkerID)
		type start struct {
			asset string
			at    time.Time
		}
		started := make(chan start, 1)
		runAt := time.Now().Add(time.Second)
		scheduled := enqueueIntegration(t, c, "scheduled", resizeArgs{AssetID: "a1"}, kiq.EnqueueRequest{RunAt: &runAt})
		if scheduled.State != kiq.StateScheduled {
			t.Fatalf("enqueued with a future runAt: %+v", scheduled)
		}
		retried := enqueueIntegration(t, c, "retried", nil, kiq.EnqueueRequest{MaxAttempts: 2})
		// One attempt suffices only if the deferral hands its claim back.
		deferred := enqueueIntegration(t, c, "deferred", nil, kiq.EnqueueRequest{MaxAttempts: 1})

		startIntegrationWorker(t, c, worker.Options{}, func(w *worker.Worker) {
			worker.Handle(w, "scheduled", func(_ context.Context, _ *worker.Job, args resizeArgs) error {
				started <- start{args.AssetID, time.Now()}
				return nil
			})
			w.Handle("retried", func(_ context.Context, job *worker.Job) error {
				if job.Attempt == 1 {
					return worker.RetryAfter("not_yet", time.Second, errors.New("try again"))
				}
				return nil
			})
			w.Handle("deferred", func(_ context.Context, job *worker.Job) error {
				if job.Deferrals == 0 {
					return worker.Defer("busy", time.Second, errors.New("not ready"))
				}
				return nil
			})
		})

		job := awaitState(t, c, scheduled.ID, kiq.StateCompleted)
		if got := <-started; got.asset != "a1" || got.at.Before(scheduled.RunAt) || job.Attempt != 1 || job.WorkerID != localWorkerID {
			t.Fatalf("scheduled job started %+v, want no earlier than %v: %+v", got, scheduled.RunAt, job)
		}
		job = awaitState(t, c, retried.ID, kiq.StateCompleted)
		if job.Attempt != 2 || job.LastError == nil || job.LastError.Code != "not_yet" {
			t.Fatalf("retried job: %+v, last error %+v", job, job.LastError)
		}
		job = awaitState(t, c, deferred.ID, kiq.StateCompleted)
		if job.Attempt != 1 || job.Deferrals != 1 || job.LastDeferral == nil || job.LastDeferral.Code != "busy" || job.LastError != nil {
			t.Fatalf("deferred job: %+v, last deferral %+v", job, job.LastDeferral)
		}
		checkAttemptCounters(t, c, 4, 1, 1)
	})
}

// TestLocalIntegrationCancelVersusComplete covers both orders: a cancellation
// recorded before the handler succeeds wins, and one after completion changes
// nothing. The running job's progress is visible meanwhile.
func TestLocalIntegrationCancelVersusComplete(t *testing.T) {
	eachLocalBackend(t, func(t *testing.T, storage backend.Backend) {
		ctx := context.Background()
		c := localIntegrationClient(t, integrationEngine(t, storage), localWorkerID)
		running := newGate()
		startIntegrationWorker(t, c, worker.Options{}, func(w *worker.Worker) {
			w.Handle("long", func(ctx context.Context, job *worker.Job) error {
				job.Progress(0.5, "halfway")
				return running.handle(ctx, job)
			})
			w.Handle("quick", func(context.Context, *worker.Job) error { return nil })
		})

		options := kiq.EnqueueRequest{UniqueKey: "asset"}
		long := enqueueIntegration(t, c, "long", nil, options)
		awaitSignal(t, running.started, "handler to start")
		job := awaitJob(t, c, long.ID, "halfway done", func(job kiq.Job) bool { return job.Progress != nil })
		if job.State != kiq.StateActive || job.Progress.Fraction != 0.5 || job.Progress.Message != "halfway" {
			t.Fatalf("running job: %+v, progress %+v", job, job.Progress)
		}
		job, err := c.Cancel(ctx, long.ID)
		if err != nil || job.State != kiq.StateActive || !job.CancelRequested {
			t.Fatalf("cancel a running job: %+v %v", job, err)
		}
		// The handler now succeeds before a heartbeat reports the cancellation,
		// so the worker must settle the rejected completion as cancelled.
		close(running.release)
		job = awaitState(t, c, long.ID, kiq.StateCancelled)
		if job.Attempt != 1 || job.LastError == nil || job.LastError.Code != kiq.FailureCancelled {
			t.Fatalf("cancelled job: %+v, last error %+v", job, job.LastError)
		}
		if _, err := c.GetByUniqueKey(ctx, options.UniqueKey); !client.IsCode(err, kiq.CodeNotFound) {
			t.Fatalf("cancelled job kept its unique key: %v", err)
		}

		quick := enqueueIntegration(t, c, "quick", nil, options)
		awaitState(t, c, quick.ID, kiq.StateCompleted)
		if job, err := c.Cancel(ctx, quick.ID); err != nil || job.State != kiq.StateCompleted {
			t.Fatalf("cancel a completed job: %+v %v", job, err)
		}
		checkAttemptCounters(t, c, 2, 1, 0)
	})
}

// TestLocalIntegrationLeaseRecoveryAndRenewal abandons a claim, then runs the
// job for several lease lengths. It needs over a minute, so it uses only the
// virtual clock.
func TestLocalIntegrationLeaseRecoveryAndRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		engine := integrationEngine(t, memory.New())
		c := localIntegrationClient(t, engine, localWorkerID)
		job := enqueueIntegration(t, c, "long", nil, kiq.EnqueueRequest{MaxAttempts: 2})
		lease, err := localIntegrationClient(t, engine, "crashed").Fetch(ctx, kiq.FetchRequest{Queues: []string{"default"}, LeaseSeconds: kiq.MinLeaseSeconds})
		if err != nil || lease == nil || lease.Job.ID != job.ID {
			t.Fatalf("Fetch: %+v %v", lease, err)
		}
		startIntegrationWorker(t, c, worker.Options{}, func(w *worker.Worker) {
			w.Handle("long", func(ctx context.Context, _ *worker.Job) error {
				select {
				case <-time.After(4 * kiq.MinLeaseSeconds * time.Second):
					return nil
				case <-ctx.Done():
					return context.Cause(ctx)
				}
			})
		})

		// One lease to expire, four to run, and one to spare.
		time.Sleep(6 * kiq.MinLeaseSeconds * time.Second)
		job, err = c.Get(ctx, job.ID)
		if err != nil || job.State != kiq.StateCompleted || job.Attempt != 2 || job.WorkerID != localWorkerID ||
			job.LastError == nil || job.LastError.Code != kiq.FailureLeaseExpired {
			t.Fatalf("recovered job: %+v, last error %+v, %v", job, job.LastError, err)
		}
		checkAttemptCounters(t, c, 2, 1, 0)
	})
}

// TestLocalIntegrationDrain checks that a stopping worker finishes its running
// job without claiming the next one.
func TestLocalIntegrationDrain(t *testing.T) {
	eachLocalBackend(t, func(t *testing.T, storage backend.Backend) {
		c := localIntegrationClient(t, integrationEngine(t, storage), localWorkerID)
		running := newGate()
		w := startIntegrationWorker(t, c, worker.Options{}, func(w *worker.Worker) { w.Handle("work", running.handle) })
		first := enqueueIntegration(t, c, "work", nil, kiq.EnqueueRequest{})
		awaitSignal(t, running.started, "handler to start")
		next := enqueueIntegration(t, c, "work", nil, kiq.EnqueueRequest{})

		w.stop()
		select {
		case <-w.done:
			t.Fatal("Run returned while its job was still running")
		case <-time.After(50 * time.Millisecond):
		}
		close(running.release)
		w.awaitStopped(t)
		if job, err := c.Get(context.Background(), first.ID); err != nil || job.State != kiq.StateCompleted || job.Attempt != 1 {
			t.Fatalf("drained job: %+v %v", job, err)
		}
		if job, err := c.Get(context.Background(), next.ID); err != nil || job.State != kiq.StatePending || job.Attempt != 0 {
			t.Fatalf("job claimed by a stopping worker: %+v %v", job, err)
		}
	})
}

// TestLocalIntegrationForcedStop checks that a job outlasting the shutdown
// grace period is handed to a replacement worker, and that stopping an idle
// worker interrupts its long poll.
func TestLocalIntegrationForcedStop(t *testing.T) {
	eachLocalBackend(t, func(t *testing.T, storage backend.Backend) {
		c := localIntegrationClient(t, integrationEngine(t, storage), localWorkerID)
		stuck := newGate() // never released
		w := startIntegrationWorker(t, c, worker.Options{ShutdownTimeout: 50 * time.Millisecond}, func(w *worker.Worker) {
			w.Handle("work", stuck.handle)
		})
		enqueued := enqueueIntegration(t, c, "work", nil, kiq.EnqueueRequest{})
		awaitSignal(t, stuck.started, "handler to start")
		w.stop()
		w.awaitStopped(t)
		job := awaitState(t, c, enqueued.ID, kiq.StatePending)
		if job.Attempt != 1 || job.LastError == nil || job.LastError.Code != "worker_stopped" {
			t.Fatalf("interrupted job: %+v, last error %+v", job, job.LastError)
		}

		const waitSeconds = 7
		replacement := startIntegrationWorker(t, c, worker.Options{WaitSeconds: waitSeconds}, func(w *worker.Worker) {
			w.Handle("work", func(context.Context, *worker.Job) error { return nil })
		})
		if job := awaitState(t, c, enqueued.ID, kiq.StateCompleted); job.Attempt != 2 {
			t.Fatalf("replacement's job: %+v", job)
		}
		time.Sleep(50 * time.Millisecond) // let the idle worker start polling
		stopping := time.Now()
		replacement.stop()
		replacement.awaitStopped(t)
		if elapsed := time.Since(stopping); elapsed > waitSeconds*time.Second/2 {
			t.Fatalf("idle worker took %v to stop, as if its long poll were not interrupted", elapsed)
		}
	})
}

// TestLocalIntegrationMixedModes shares storage between an embedding
// application and a kiqd replica, each with its own engine. The producer uses
// one and the worker the other, in both directions.
func TestLocalIntegrationMixedModes(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		for _, localWorker := range []bool{true, false} {
			name := kind + "/local producer and HTTP worker"
			if localWorker {
				name = kind + "/HTTP producer and local worker"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				embedded, kiqd := sharedBackends(t, kind)
				producer := localIntegrationClient(t, integrationEngine(t, embedded), localWorkerID)
				consumer, workerID := remoteIntegrationClient(t, integrationEngine(t, kiqd)), "test"
				if localWorker {
					producer, consumer, workerID = consumer, producer, localWorkerID
				}

				running := newGate()
				assets := make(chan string, 1)
				// The long poll outlasts awaitSignal, so a repeated fetch cannot
				// hide an engine that misses jobs enqueued through the other.
				options := worker.Options{WaitSeconds: kiq.MinLeaseSeconds - 1}
				startIntegrationWorker(t, consumer, options, func(w *worker.Worker) {
					w.Handle("long", running.handle)
					worker.Handle(w, "resize", func(_ context.Context, _ *worker.Job, args resizeArgs) error {
						assets <- args.AssetID
						return nil
					})
				})
				awaitWorkerListed(t, producer, workerID)

				// The worker is already polling the other engine, so it finds
				// this job through storage rather than a wake-up.
				long := enqueueIntegration(t, producer, "long", nil, kiq.EnqueueRequest{UniqueKey: "shared"})
				again, err := consumer.EnqueueJSON(ctx, "default", "long", nil, kiq.EnqueueRequest{UniqueKey: "shared"})
				if err != nil || again.Created || again.Job.ID != long.ID {
					t.Fatalf("duplicate through the other mode: %+v %v", again, err)
				}
				awaitSignal(t, running.started, "handler to start")
				resize := enqueueIntegration(t, producer, "resize", resizeArgs{AssetID: "a1"}, kiq.EnqueueRequest{})

				if job, err := producer.Cancel(ctx, long.ID); err != nil || job.State != kiq.StateActive || !job.CancelRequested {
					t.Fatalf("cancel through the other mode: %+v %v", job, err)
				}
				close(running.release)
				if job := awaitState(t, producer, long.ID, kiq.StateCancelled); job.WorkerID != workerID || job.Attempt != 1 {
					t.Fatalf("cancelled job: %+v, want worker %q", job, workerID)
				}
				if job := awaitState(t, producer, resize.ID, kiq.StateCompleted); job.WorkerID != workerID || job.Attempt != 1 {
					t.Fatalf("completed job: %+v, want worker %q", job, workerID)
				}
				if asset := <-assets; asset != "a1" {
					t.Fatalf("handler received asset %q", asset)
				}
				for _, c := range []integrationClient{producer, consumer} {
					checkAttemptCounters(t, c, 2, 1, 0)
				}
			})
		}
	}
}
