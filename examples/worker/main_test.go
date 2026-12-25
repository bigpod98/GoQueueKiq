package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Re-execute the test binary to exercise main's logging and real exit status.
func TestMain(m *testing.M) {
	if os.Getenv("KIQ_WORKER_TEST_MAIN") == "1" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type exampleProcess struct {
	command *exec.Cmd
	output  bytes.Buffer
	done    chan struct{}
}

func startExample(t *testing.T, url string) *exampleProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	p := &exampleProcess{command: exec.CommandContext(ctx, os.Args[0]), done: make(chan struct{})}
	for _, variable := range os.Environ() {
		if !strings.HasPrefix(variable, "KIQ_") {
			p.command.Env = append(p.command.Env, variable)
		}
	}
	p.command.Env = append(p.command.Env, "KIQ_WORKER_TEST_MAIN=1", "KIQ_URL="+url,
		"KIQ_TOKEN="+strings.Repeat("x", 32), "KIQ_ALLOW_HTTP=1")
	p.command.Stdout, p.command.Stderr = &p.output, &p.output
	if err := p.command.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	go func() {
		_ = p.command.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		cancel()
		<-p.done
	})
	return p
}

func (p *exampleProcess) wait(t *testing.T, code int) string {
	t.Helper()
	<-p.done
	output := p.output.String()
	if got := p.command.ProcessState.ExitCode(); got != code {
		t.Fatalf("exit status = %d, want %d; output:\n%s", got, code, output)
	}
	return output
}

func TestPermanentFetchFailure(t *testing.T) {
	for _, response := range []struct {
		status int
		code   string
	}{
		{http.StatusBadRequest, "invalid_request"},
		{http.StatusUnauthorized, "unauthorized"},
		{http.StatusForbidden, "forbidden"},
	} {
		t.Run(response.code, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v1/fetch" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(response.status)
				fmt.Fprintf(w, `{"error":%q,"message":"fetch rejected"}`, response.code)
			}))
			t.Cleanup(s.Close)
			output := startExample(t, s.URL).wait(t, 1)
			for _, want := range []string{"level=ERROR", "worker run failed", "check credentials, queue permissions and fetch configuration", fmt.Sprintf("%d %s: fetch rejected", response.status, response.code)} {
				if !strings.Contains(output, want) {
					t.Errorf("missing %q in output:\n%s", want, output)
				}
			}
		})
	}
}

func TestSignalShutdown(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not support sending SIGINT/SIGTERM with os.Process.Signal")
	}
	for _, signal := range []os.Signal{os.Interrupt, syscall.SIGTERM} {
		t.Run(signal.String(), func(t *testing.T) {
			fetching := make(chan struct{})
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// Consume the fetch body so net/http can detect the client's
				// disconnect and cancel this simulated long poll.
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Errorf("read fetch: %v", err)
					return
				}
				close(fetching)
				<-r.Context().Done()
			}))
			t.Cleanup(s.Close)
			p := startExample(t, s.URL)
			select {
			case <-fetching:
			case <-p.done:
				t.Fatalf("worker stopped before fetching:\n%s", p.output.String())
			}
			if err := p.command.Process.Signal(signal); err != nil {
				t.Fatal(err)
			}
			output := p.wait(t, 0)
			if !strings.Contains(output, "worker stopped") || strings.Contains(output, "level=ERROR") {
				t.Fatalf("unexpected shutdown output:\n%s", output)
			}
		})
	}
}
