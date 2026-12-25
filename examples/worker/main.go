// This example worker handles "example.sleep" jobs from the "default"
// queue, reporting progress while it sleeps. It reads KIQ_URL and
// KIQ_TOKEN.
//
//	kiq enqueue --queue default --type example.sleep --args '{"seconds": 5}'
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/worker"
)

type sleepArgs struct {
	Seconds int `json:"seconds"`
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	c, err := client.New(os.Getenv("KIQ_URL"), os.Getenv("KIQ_TOKEN"), client.Options{AllowHTTP: os.Getenv("KIQ_ALLOW_HTTP") == "1"})
	if err != nil {
		log.Error("client", "error", err)
		os.Exit(1)
	}
	w, err := worker.New(worker.Options{Client: c, Queues: []worker.Queue{{Name: "default"}}, Concurrency: 2, Log: log})
	if err != nil {
		log.Error("worker", "error", err)
		os.Exit(1)
	}
	worker.Handle(w, "example.sleep", func(ctx context.Context, job *worker.Job, args sleepArgs) error {
		for i := range args.Seconds {
			job.Progress(float64(i)/float64(args.Seconds), "sleeping")
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
		return nil
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.Run(ctx); err != nil {
		log.Error("worker run failed", "error", err)
		os.Exit(1)
	}
}
