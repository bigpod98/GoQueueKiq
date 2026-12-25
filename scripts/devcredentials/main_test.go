package main

import (
	"bytes"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/bigpod98/GoQueueKiq/server"
)

func TestSessionCredentials(t *testing.T) {
	var previous string
	for range 2 {
		t.Chdir(t.TempDir())
		if err := generate(); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(".kiq-dev/token")
		if err != nil {
			t.Fatal(err)
		}
		token := strings.TrimSpace(string(raw))
		if err := generate(); err == nil {
			t.Fatal("overwrote an existing session")
		}
		data, err := os.ReadFile(".kiq-dev/credentials.json")
		if err != nil {
			t.Fatal(err)
		}
		creds, err := server.ParseCredentials(data)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(token)) || creds.Authenticate(token) == nil || creds.Authenticate(previous) != nil {
			t.Fatal("expected only the fresh token to work and only its hash to be stored in JSON")
		}
		previous = token
		if runtime.GOOS != "windows" {
			for _, name := range []string{".kiq-dev", ".kiq-dev/token", ".kiq-dev/credentials.json"} {
				info, err := os.Stat(name)
				if err != nil {
					t.Fatal(err)
				}
				if info.Mode().Perm()&0077 != 0 {
					t.Errorf("%s is accessible to other users", name)
				}
			}
		}
	}
}
