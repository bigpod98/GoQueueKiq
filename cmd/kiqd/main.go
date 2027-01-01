// kiqd serves the GoQueueKiq HTTP API on top of Redis (or, for development
// and tests, memory). Producers and workers authenticate with bearer tokens
// listed in a credential file; see api/http.md.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

var version = "dev"

func env(name, fallback string) string { return cmp.Or(os.Getenv(name), fallback) }

// numericEnv preserves explicitly empty values so parsing reports them.
func numericEnv(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "kiqd:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("kiqd", flag.ContinueOnError)
	listen := flags.String("listen", env("KIQ_LISTEN", "127.0.0.1:7480"), "address to listen on (KIQ_LISTEN)")
	backendName := flags.String("backend", env("KIQ_BACKEND", "redis"), "storage backend: redis or memory (KIQ_BACKEND)")
	redisURL := flags.String("redis-url", "", "redis:// or rediss:// URL (KIQ_REDIS_URL; prefer the variable when the URL holds a password)")
	redisPrefix := flags.String("redis-prefix", env("KIQ_REDIS_PREFIX", redisbackend.DefaultPrefix), "key prefix (KIQ_REDIS_PREFIX)")
	credentialsPath := flags.String("credentials", env("KIQ_CREDENTIALS", ""), "credential file (KIQ_CREDENTIALS)")
	tlsCert := flags.String("tls-cert", env("KIQ_TLS_CERT", ""), "TLS certificate file; serves HTTPS with --tls-key (KIQ_TLS_CERT)")
	tlsKey := flags.String("tls-key", env("KIQ_TLS_KEY", ""), "TLS key file (KIQ_TLS_KEY)")
	completedRetention := flags.String("completed-retention", numericEnv("KIQ_COMPLETED_RETENTION", server.DefaultCompletedRetention.String()), "keep completed and cancelled jobs (KIQ_COMPLETED_RETENTION)")
	deadRetention := flags.String("dead-retention", numericEnv("KIQ_DEAD_RETENTION", server.DefaultDeadRetention.String()), "keep dead jobs (KIQ_DEAD_RETENTION)")
	argsLimit := flags.String("args-limit", numericEnv("KIQ_ARGS_LIMIT", strconv.Itoa(kiq.DefaultArgsLimit)), "maximum job args in bytes (KIQ_ARGS_LIMIT)")
	dashboardMode := flags.String("dashboard", env("KIQ_DASHBOARD", dashboardOff), "serve the web dashboard at /dashboard/ to unrestricted admins: off, read-only or read-write (KIQ_DASHBOARD)")
	logFormat := flags.String("log-format", env("KIQ_LOG_FORMAT", "text"), "log format: text or json (KIQ_LOG_FORMAT)")
	showVersion := flags.Bool("version", false, "print the version")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *showVersion {
		fmt.Println("kiqd", version)
		return nil
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}

	completed, err := positiveDuration("--completed-retention (KIQ_COMPLETED_RETENTION)", *completedRetention)
	if err != nil {
		return err
	}
	dead, err := positiveDuration("--dead-retention (KIQ_DEAD_RETENTION)", *deadRetention)
	if err != nil {
		return err
	}
	limit, err := strconv.Atoi(*argsLimit)
	if err != nil || limit <= 0 {
		return errors.New("--args-limit (KIQ_ARGS_LIMIT) must be a positive integer")
	}

	if *dashboardMode != dashboardOff && *dashboardMode != dashboardReadOnly && *dashboardMode != dashboardReadWrite {
		return errors.New("--dashboard (KIQ_DASHBOARD) must be off, read-only or read-write")
	}

	var handler slog.Handler
	switch *logFormat {
	case "json":
		handler = slog.NewJSONHandler(os.Stderr, nil)
	case "text":
		handler = slog.NewTextHandler(os.Stderr, nil)
	default:
		return errors.New("--log-format must be text or json")
	}
	log := slog.New(handler)

	if *credentialsPath == "" {
		return errors.New("--credentials (KIQ_CREDENTIALS) is required")
	}
	credentials, err := server.LoadCredentials(*credentialsPath)
	if err != nil {
		return err
	}
	if (*tlsCert == "") != (*tlsKey == "") {
		return errors.New("--tls-cert and --tls-key must be set together")
	}

	store, err := openBackend(*backendName, cmp.Or(*redisURL, os.Getenv("KIQ_REDIS_URL")), *redisPrefix, log)
	if err != nil {
		return err
	}
	defer store.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pingCtx, cancelPing := context.WithTimeout(ctx, 10*time.Second)
	err = store.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("backend: %w", err)
	}

	engine := server.NewEngine(server.Config{
		Backend: store, Log: log, ArgsLimit: limit,
		CompletedRetention: completed, DeadRetention: dead,
	})
	engineDone := make(chan struct{})
	go func() { engine.Run(ctx); close(engineDone) }()

	httpServer := &http.Server{
		Addr:              *listen,
		Handler:           withDashboard(*dashboardMode, engine, server.NewHandler(engine, credentials, log), log),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		// Long polls hold responses for up to kiq.MaxWaitSeconds.
		WriteTimeout: time.Duration(kiq.MaxWaitSeconds)*time.Second + 30*time.Second,
		IdleTimeout:  2 * time.Minute,
		ErrorLog:     slog.NewLogLogger(handler, slog.LevelWarn),
	}
	serveErr := make(chan error, 1)
	go func() {
		log.Info("kiqd listening", "address", *listen, "backend", *backendName, "tls", *tlsCert != "", "dashboard", *dashboardMode, "version", version)
		if *tlsCert != "" {
			serveErr <- httpServer.ListenAndServeTLS(*tlsCert, *tlsKey)
		} else {
			serveErr <- httpServer.ListenAndServe()
		}
	}()
	select {
	case err := <-serveErr:
		stop()
		<-engineDone
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err = shutdownHTTP(shutdownCtx, httpServer, engine)
	<-engineDone
	return err
}

func openBackend(name, redisURL, redisPrefix string, log *slog.Logger) (backend.Backend, error) {
	switch name {
	case "redis":
		if redisURL == "" {
			return nil, errors.New("--redis-url (KIQ_REDIS_URL) is required for the redis backend")
		}
		return redisbackend.Open(redisURL, redisbackend.Options{Prefix: redisPrefix})
	case "memory":
		log.Warn("using the memory backend: jobs are lost when kiqd stops")
		return memory.New(), nil
	default:
		return nil, errors.New("--backend must be redis or memory")
	}
}

func positiveDuration(name, raw string) (time.Duration, error) {
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return value, nil
}

// shutdownHTTP stops long polls and drains mutations using their original
// request contexts. Only the drain deadline forces connections closed.
func shutdownHTTP(ctx context.Context, httpServer *http.Server, engine *server.Engine) error {
	engine.StopFetching()
	if err := httpServer.Shutdown(ctx); err != nil {
		_ = httpServer.Close()
		return err
	}
	return nil
}
