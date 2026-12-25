// Command devcredentials prepares a private directory for make dev-kiqd.
package main

import (
	"fmt"
	"os"

	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func main() {
	if err := generate(); err != nil {
		fmt.Fprintln(os.Stderr, "devcredentials:", err)
		os.Exit(1)
	}
}

func generate() error {
	// Refuse to overwrite another session or follow an existing symlink.
	if err := os.Mkdir(".kiq-dev", 0700); err != nil {
		return err
	}
	token := kiq.NewToken()
	data := fmt.Sprintf(`{"credentials":[{"id":"dev","roles":["admin"],"tokenSha256":%q}]}`, server.HashToken(token))
	if err := os.WriteFile(".kiq-dev/credentials.json", []byte(data), 0600); err != nil {
		os.RemoveAll(".kiq-dev")
		return err
	}
	if err := os.WriteFile(".kiq-dev/token", []byte(token+"\n"), 0600); err != nil {
		os.RemoveAll(".kiq-dev")
		return err
	}
	return nil
}
