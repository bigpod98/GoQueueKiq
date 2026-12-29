// Run a scheduled job without kiqd, Redis, a listener or a token.
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"sync"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/bigpod98/GoQueueKiq/worker"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	store := memory.New()
	defer store.Close()
	engine := server.NewEngine(server.Config{Backend: store, Log: slog.Default()})
	c, err := server.NewLocalClient(engine, "local-example")
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var maintenance sync.WaitGroup
	maintenance.Go(func() { engine.Run(ctx) })
	defer func() { cancel(); maintenance.Wait() }()

	// This example drains after one handler. A service can use a signal
	// context instead and keep processing until shutdown.
	work, stop := context.WithCancel(ctx)
	defer stop()
	w, err := worker.New(worker.Options{Client: c, Queues: []worker.Queue{{Name: "default"}}, Log: slog.Default()})
	if err != nil {
		return err
	}
	worker.Handle(w, "greet", func(_ context.Context, job *worker.Job, name string) error {
		fmt.Printf("Hello, %s!\n", name)
		stop()
		return nil
	})

	at := time.Now().Add(250 * time.Millisecond)
	result, err := c.EnqueueJSON(ctx, "default", "greet", "GoQueueKiq", kiq.EnqueueRequest{RunAt: &at})
	if err != nil {
		return err
	}
	if err := w.Run(work); err != nil {
		return err
	}
	job, err := c.Get(ctx, result.Job.ID)
	if err != nil {
		return err
	}
	if job.State != kiq.StateCompleted {
		return fmt.Errorf("job ended in %s", job.State)
	}
	fmt.Println(job.ID, job.State)
	return nil
}
