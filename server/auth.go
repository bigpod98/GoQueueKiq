package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Role grants a set of API operations.
type Role string

const (
	// RoleProducer enqueues, inspects, and cancels jobs.
	RoleProducer Role = "producer"
	// RoleWorker fetches jobs and operates on its own leases.
	RoleWorker Role = "worker"
	// RoleMetrics reads /metrics.
	RoleMetrics Role = "metrics"
	// RoleAdmin may do everything, including retrying and deleting jobs and
	// listing queues, statistics, and workers when queue access is unrestricted.
	RoleAdmin Role = "admin"
)

// MinTokenLength is the shortest accepted token.
const MinTokenLength = 32

// Credential is one authenticated identity.
type Credential struct {
	ID    string
	Roles []Role
	// Queues restricts the queues the credential may use: exact names, or
	// prefixes ending in '*'. Empty allows every queue and permits global
	// observability endpoints when the credential holds the required role.
	Queues []string
}

// Has reports whether the credential holds the role or admin.
func (c *Credential) Has(role Role) bool {
	return slices.Contains(c.Roles, role) || slices.Contains(c.Roles, RoleAdmin)
}

// Restricted reports whether the credential is limited to some queues.
func (c *Credential) Restricted() bool { return len(c.Queues) > 0 }

// Allows reports whether the credential may use the queue.
func (c *Credential) Allows(queue string) bool {
	if !c.Restricted() {
		return true
	}
	for _, pattern := range c.Queues {
		if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
			if strings.HasPrefix(queue, prefix) {
				return true
			}
		} else if queue == pattern {
			return true
		}
	}
	return false
}

// Credentials maps token hashes to credentials.
type Credentials struct {
	byHash map[[sha256.Size]byte]*Credential
}

// CredentialsFile is the credential file format. It holds SHA-256 hashes of
// tokens, never the tokens themselves.
type CredentialsFile struct {
	Credentials []struct {
		ID          string   `json:"id"`
		TokenSHA256 string   `json:"tokenSha256"`
		Roles       []Role   `json:"roles"`
		Queues      []string `json:"queues,omitempty"`
	} `json:"credentials"`
}

// ParseCredentials decodes and validates a credential file.
func ParseCredentials(data []byte) (*Credentials, error) {
	var file CredentialsFile
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("credentials: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("credentials: expected exactly one JSON document")
	}
	credentials := &Credentials{byHash: map[[sha256.Size]byte]*Credential{}}
	ids := map[string]bool{}
	for _, entry := range file.Credentials {
		if !kiq.ValidName(entry.ID) || ids[entry.ID] {
			return nil, fmt.Errorf("credentials: invalid or duplicate ID %q", entry.ID)
		}
		decoded, err := hex.DecodeString(strings.ToLower(entry.TokenSHA256))
		if err != nil || len(decoded) != sha256.Size {
			return nil, fmt.Errorf("credentials: %q needs a 64-digit hex tokenSha256", entry.ID)
		}
		if len(entry.Roles) == 0 {
			return nil, fmt.Errorf("credentials: %q has no roles", entry.ID)
		}
		for _, role := range entry.Roles {
			if role != RoleProducer && role != RoleWorker && role != RoleMetrics && role != RoleAdmin {
				return nil, fmt.Errorf("credentials: %q has unknown role %q", entry.ID, role)
			}
		}
		for _, pattern := range entry.Queues {
			if !kiq.ValidName(strings.TrimSuffix(pattern, "*")) {
				return nil, fmt.Errorf("credentials: %q has invalid queue pattern %q", entry.ID, pattern)
			}
		}
		hash := [sha256.Size]byte(decoded)
		if _, exists := credentials.byHash[hash]; exists {
			return nil, fmt.Errorf("credentials: %q reuses another credential's token", entry.ID)
		}
		ids[entry.ID] = true
		credentials.byHash[hash] = &Credential{ID: entry.ID, Roles: entry.Roles, Queues: entry.Queues}
	}
	if len(credentials.byHash) == 0 {
		return nil, fmt.Errorf("credentials: no credentials")
	}
	return credentials, nil
}

// LoadCredentials reads a credential file.
func LoadCredentials(path string) (*Credentials, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("credentials: %w", err)
	}
	return ParseCredentials(data)
}

// Authenticate returns the credential for a token, or nil.
func (c *Credentials) Authenticate(token string) *Credential {
	if len(token) < MinTokenLength {
		return nil
	}
	return c.byHash[sha256.Sum256([]byte(token))]
}

// HashToken returns the hex SHA-256 of a token for the credential file.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
