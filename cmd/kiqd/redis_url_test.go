package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestRedisURLStartupProcess(t *testing.T) {
	if os.Getenv("KIQ_TEST_BAD_REDIS_URL_PROCESS") != "1" {
		return
	}
	os.Args = []string{"kiqd", "--backend", "redis"}
	main()
}

func TestRedisURLStartupDiagnostics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.json")
	data := fmt.Sprintf(`{"credentials":[{"id":"test","roles":["metrics"],"tokenSha256":%q}]}`, server.HashToken(kiq.NewToken()))
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KIQ_CREDENTIALS", path)

	const secret = "fakeRedisPassword84"
	for _, raw := range []string{
		"redis://user:" + secret + "@localhost:bad/0",
		"redis://user:" + secret + "%zz@localhost/0",
		"redis://user:" + secret + "@localhost/0?read_timeout=" + secret,
		"redis://user:" + secret + "@localhost/0?" + secret + "=bad",
	} {
		t.Setenv("KIQ_REDIS_URL", raw)
		t.Setenv("KIQ_TEST_BAD_REDIS_URL_PROCESS", "1")
		// Launch the actual main error-printing path, capturing stdout and stderr.
		cmd := exec.Command(os.Args[0], "-test.run=^TestRedisURLStartupProcess$")
		output, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatal("invalid URL did not fail startup")
		}
		if strings.Contains(string(output), secret) {
			t.Fatal("startup output leaked credential")
		}
		if !strings.Contains(string(output), "kiqd: redis URL: invalid URL or options") {
			t.Fatalf("unexpected startup output: %s", output)
		}
	}
}
