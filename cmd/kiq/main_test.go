package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// TestMain runs the CLI itself when a test re-executes the test binary
// with KIQ_CLI_TEST_MAIN set, so tests exercise the real process: its
// arguments, output streams, and exit status.
func TestMain(m *testing.M) {
	if os.Getenv("KIQ_CLI_TEST_MAIN") == "1" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type result struct {
	stdout, stderr string
	code           int
}

// kiqCLI runs the CLI with args, the given token and URL, and no other
// KIQ_ variables from the environment.
func kiqCLI(t *testing.T, url, token string, args ...string) result {
	t.Helper()
	command := exec.Command(os.Args[0], args...)
	for _, variable := range os.Environ() {
		if !strings.HasPrefix(variable, "KIQ_") {
			command.Env = append(command.Env, variable)
		}
	}
	command.Env = append(command.Env, "KIQ_CLI_TEST_MAIN=1", "KIQ_TOKEN="+token, "KIQ_URL="+url)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	err := command.Run()
	code := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return result{stdout.String(), stderr.String(), code}
}

var tokens = map[string]string{
	"admin":    strings.Repeat("a", 32),
	"scoped":   strings.Repeat("s", 32),
	"producer": strings.Repeat("p", 32),
}

func startServer(t *testing.T) (string, *server.Engine) {
	t.Helper()
	credentials, err := server.ParseCredentials([]byte(fmt.Sprintf(`{"credentials": [
		{"id": "admin", "tokenSha256": %q, "roles": ["admin"]},
		{"id": "scoped", "tokenSha256": %q, "roles": ["admin"], "queues": ["media.*"]},
		{"id": "producer", "tokenSha256": %q, "roles": ["producer"]}
	]}`, server.HashToken(tokens["admin"]), server.HashToken(tokens["scoped"]), server.HashToken(tokens["producer"]))))
	if err != nil {
		t.Fatal(err)
	}
	engine := server.NewEngine(server.Config{Backend: memory.New()})
	httpServer := httptest.NewServer(server.NewHandler(engine, credentials, nil))
	t.Cleanup(httpServer.Close)
	return httpServer.URL, engine
}

func TestHelp(t *testing.T) {
	got := kiqCLI(t, "", "", "help")
	if got.code != 0 {
		t.Fatalf("help: %+v", got)
	}
	for _, want := range []string{"queue QUEUE", "pause QUEUE", "resume QUEUE", "kiq pause --url"} {
		if !strings.Contains(got.stdout, want) {
			t.Fatalf("help lacks %q:\n%s", want, got.stdout)
		}
	}
	for _, command := range []string{"queue", "pause", "resume"} {
		got := kiqCLI(t, "", "", command, "--help")
		want := fmt.Sprintf("Usage: kiq %s [options] QUEUE", command)
		if got.code != 0 || !strings.Contains(got.stderr, want) || !strings.Contains(got.stderr, "--url string") ||
			!strings.Contains(got.stderr, "--allow-insecure-http") || got.stdout != "" {
			t.Fatalf("%s --help: %+v", command, got)
		}
	}
}

func decode(t *testing.T, got result) kiq.QueueStats {
	t.Helper()
	var stats kiq.QueueStats
	if got.code != 0 {
		t.Fatalf("exit %d: %s", got.code, got.stderr)
	}
	if err := json.Unmarshal([]byte(got.stdout), &stats); err != nil {
		t.Fatalf("output %q: %v", got.stdout, err)
	}
	return stats
}

func TestPauseResumeCommands(t *testing.T) {
	url, engine := startServer(t)
	ctx := context.Background()
	if _, err := engine.Enqueue(ctx, kiq.EnqueueRequest{Queue: "media.encode", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	admin := tokens["admin"]

	paused := decode(t, kiqCLI(t, "", admin, "pause", "--url", url, "--allow-insecure-http", "media.encode"))
	if paused.Name != "media.encode" || !paused.Paused || paused.PausedAt == nil || paused.Pending != 1 {
		t.Fatalf("pause: %+v", paused)
	}
	if lease, err := engine.Fetch(ctx, "w", kiq.FetchRequest{Queues: []string{"media.encode"}}); err != nil || lease != nil {
		t.Fatalf("fetched from a paused queue: %+v %v", lease, err)
	}
	// KIQ_URL works too, and repeating keeps the pause time.
	again := decode(t, kiqCLI(t, url, admin, "pause", "--allow-insecure-http", "media.encode"))
	if !again.Paused || !again.PausedAt.Equal(*paused.PausedAt) {
		t.Fatalf("repeated pause: %+v", again)
	}
	if got := decode(t, kiqCLI(t, url, admin, "queue", "--allow-insecure-http", "media.encode")); !got.Paused || got.Pending != 1 {
		t.Fatalf("queue: %+v", got)
	}
	listed := kiqCLI(t, url, admin, "queues", "--allow-insecure-http")
	var queues []kiq.QueueStats
	if err := json.Unmarshal([]byte(listed.stdout), &queues); err != nil || len(queues) != 1 || !queues[0].Paused {
		t.Fatalf("queues: %+v %v", listed, err)
	}

	// A scoped admin controls its own queues only.
	if got := kiqCLI(t, url, tokens["scoped"], "pause", "--allow-insecure-http", "private"); got.code != 1 ||
		!strings.Contains(got.stderr, "403 forbidden") || got.stdout != "" {
		t.Fatalf("scoped pause of another queue: %+v", got)
	}
	if got := kiqCLI(t, url, tokens["producer"], "resume", "--allow-insecure-http", "media.encode"); got.code != 1 ||
		!strings.Contains(got.stderr, "403 forbidden") {
		t.Fatalf("producer resume: %+v", got)
	}
	for _, args := range [][]string{{"pause"}, {"resume", "a", "b"}, {"queue"}} {
		got := kiqCLI(t, url, admin, append([]string{args[0], "--allow-insecure-http"}, args[1:]...)...)
		if got.code != 1 || !strings.Contains(got.stderr, "takes exactly one argument") {
			t.Fatalf("%v: %+v", args, got)
		}
	}
	if got := kiqCLI(t, url, admin, "pause", "--allow-insecure-http", "bad name"); got.code != 1 ||
		!strings.Contains(got.stderr, "400 invalid_request") {
		t.Fatalf("pause of an invalid name: %+v", got)
	}
	if stats, err := engine.Queue(ctx, "media.encode"); err != nil || !stats.Paused {
		t.Fatalf("failed commands changed the queue: %+v %v", stats, err)
	}

	resumed := decode(t, kiqCLI(t, url, tokens["scoped"], "resume", "--allow-insecure-http", "media.encode"))
	if resumed.Paused || resumed.PausedAt != nil || strings.Contains(kiqCLI(t, url, admin, "queue", "--allow-insecure-http", "media.encode").stdout, "pausedAt") {
		t.Fatalf("resume: %+v", resumed)
	}
	if got := decode(t, kiqCLI(t, url, admin, "resume", "--allow-insecure-http", "media.encode")); got.Paused {
		t.Fatalf("repeated resume: %+v", got)
	}
	if lease, err := engine.Fetch(ctx, "w", kiq.FetchRequest{Queues: []string{"media.encode"}}); err != nil || lease == nil {
		t.Fatalf("fetch after resume: %+v %v", lease, err)
	}
}
