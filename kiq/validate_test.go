package kiq

import (
	"strings"
	"testing"
)

func TestValidUniqueKeyEncoding(t *testing.T) {
	for _, key := range []string{"ascii", "映像:🎞", "replacement:�", strings.Repeat("é", 128)} {
		if !ValidUniqueKey(key) {
			t.Errorf("rejected valid key %q", key)
		}
	}
	for _, key := range []string{"", "\xff", "a\xc0\xaf", "\xed\xa0\x80", "\xe2\x82", "a\n", strings.Repeat("é", 129)} {
		if ValidUniqueKey(key) {
			t.Errorf("accepted invalid key %q", key)
		}
	}
}
