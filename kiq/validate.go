package kiq

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"regexp"
	"time"
	"unicode"
	"unicode/utf8"
)

// Limits and defaults applied to every job.
const (
	DefaultMaxAttempts = 25
	MaxMaxAttempts     = 1000
	// DefaultMaxDeferrals and MaxMaxDeferrals bound how often a job may be
	// deferred; DefaultDeferSeconds is the wait when a deferral names none.
	DefaultMaxDeferrals = 100
	MaxMaxDeferrals     = 10000
	DefaultDeferSeconds = 30
	DefaultArgsLimit    = 1 << 20
	// MaxArgsDepth leaves three of encoding/json's 10000 container levels
	// for the list response object, jobs array, and job object.
	MaxArgsDepth       = 9997
	MaxUniqueKeyLength = 256
	MaxRequires        = 16
	MaxTimeoutSeconds  = 7 * 24 * 3600
	// MinLeaseSeconds, DefaultLeaseSeconds, and MaxLeaseSeconds bound
	// FetchRequest.LeaseSeconds. Heartbeats are sent every quarter of a lease.
	MinLeaseSeconds     = 15
	DefaultLeaseSeconds = 60
	MaxLeaseSeconds     = 600
	MaxWaitSeconds      = 60
	MaxFetchQueues      = 64
)

var (
	namePattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	labelPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$`)
	codePattern  = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

	// Every millisecond in the four-digit UTC year range also fits the
	// backend's exact signed 53-bit timestamp range.
	minRunAt = time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
	endRunAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
)

// ValidName reports whether s is a valid queue name, job type, worker ID, or
// instance name: 1–128 letters, digits, '.', '_', ':', or '-', starting with
// a letter or digit.
func ValidName(s string) bool { return namePattern.MatchString(s) }

// ValidCode reports whether s is a valid failure code.
func ValidCode(s string) bool { return codePattern.MatchString(s) }

// ValidUniqueKey reports whether s is nonempty printable UTF-8, at most 256 bytes.
func ValidUniqueKey(s string) bool {
	if s == "" || len(s) > MaxUniqueKeyLength || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}

// ValidateLabels checks worker labels or job requirements: at most 16 pairs
// of 1–64 letters, digits, '.', '_', '/', or '-'.
func ValidateLabels(labels map[string]string) error {
	if len(labels) > MaxRequires {
		return fmt.Errorf("at most %d labels", MaxRequires)
	}
	for key, value := range labels {
		if !labelPattern.MatchString(key) || !labelPattern.MatchString(value) {
			return fmt.Errorf("invalid label %q=%q", key, value)
		}
	}
	return nil
}

// Validate checks an enqueue request against the limits. argsLimit of zero
// uses DefaultArgsLimit.
func (r *EnqueueRequest) Validate(argsLimit int) error {
	if argsLimit <= 0 {
		argsLimit = DefaultArgsLimit
	}
	switch {
	case !ValidName(r.Queue):
		return fmt.Errorf("invalid queue %q", r.Queue)
	case !ValidName(r.Type):
		return fmt.Errorf("invalid type %q", r.Type)
	case r.UniqueKey != "" && !ValidUniqueKey(r.UniqueKey):
		return fmt.Errorf("uniqueKey must be printable UTF-8 and 1-%d bytes", MaxUniqueKeyLength)
	case r.MaxAttempts < 0 || r.MaxAttempts > MaxMaxAttempts:
		return fmt.Errorf("maxAttempts must be between 1 and %d, or 0 for the default (%d)", MaxMaxAttempts, DefaultMaxAttempts)
	case r.MaxDeferrals < 0 || r.MaxDeferrals > MaxMaxDeferrals:
		return fmt.Errorf("maxDeferrals must be between 1 and %d, or 0 for the default (%d)", MaxMaxDeferrals, DefaultMaxDeferrals)
	case r.TimeoutSeconds < 0 || r.TimeoutSeconds > MaxTimeoutSeconds:
		return fmt.Errorf("timeoutSeconds must be between 0 and %d", MaxTimeoutSeconds)
	case len(r.Args) > argsLimit:
		return fmt.Errorf("args exceed %d bytes", argsLimit)
	}
	if len(r.Args) > 0 && (!utf8.Valid(r.Args) || !json.Valid(r.Args)) {
		return fmt.Errorf("args must be valid UTF-8 JSON")
	}
	if len(r.Args) >= 2*(MaxArgsDepth+1) && exceedsArgsDepth(r.Args) {
		return fmt.Errorf("args must have at most %d nested arrays and objects", MaxArgsDepth)
	}
	if r.RunAt != nil {
		runAt := r.RunAt.UTC().Truncate(time.Millisecond)
		if runAt.Before(minRunAt) || !runAt.Before(endRunAt) {
			return fmt.Errorf("runAt must normalize to a UTC year between 0000 and 9999")
		}
	}
	return ValidateLabels(r.Requires)
}

// exceedsArgsDepth counts containers in syntactically valid JSON without
// decoding opaque args (including numbers outside the float64 range).
func exceedsArgsDepth(args []byte) bool {
	depth := 0
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case '[', '{':
			depth++
			if depth > MaxArgsDepth {
				return true
			}
		case ']', '}':
			depth--
		case '"':
			for i++; args[i] != '"'; i++ {
				if args[i] == '\\' {
					i++
				}
			}
		}
	}
	return false
}

// NewID returns a time-ordered 32-digit hex identifier: 48 bits of Unix
// milliseconds followed by 80 random bits.
func NewID(now time.Time) string {
	var id [16]byte
	binary.BigEndian.PutUint64(id[:8], uint64(now.UnixMilli())<<16)
	if _, err := rand.Read(id[6:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(id[:])
}

// NewToken returns a random 64-digit hex secret for lease IDs and
// credentials.
func NewToken() string {
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(token[:])
}

// MaxBackoff caps automatic retry delays, including jitter, at 30 days.
const MaxBackoff = 30 * 24 * time.Hour

// Backoff is Sidekiq's retry delay after the given attempt (counting from
// 1): attempt⁴ + 15 seconds plus up to 9×attempt seconds of jitter. The
// 25 default attempts span about three weeks. Delays saturate at MaxBackoff.
func Backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := math.Pow(float64(attempt), 4) + 15
	jitter := float64(mathrand.IntN(10)) * float64(attempt)
	seconds := min(base+jitter, MaxBackoff.Seconds())
	return time.Duration(seconds * float64(time.Second))
}
