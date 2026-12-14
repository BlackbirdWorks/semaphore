package storekit_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// FuzzValidKey holds the key rule of the file stores (the one that keeps a key below its root) to: an accepted key is
// a clean relative path: not empty, no leading or trailing slash, no empty, "." or ".." element, no backslash and
// no NUL.
func FuzzValidKey(f *testing.F) {
	for _, seed := range []string{
		"a.yaml", "dir/a.yaml", "../a.yaml", "/a.yaml", "a/../b", "a/./b", "a//b", "a/", ".", "..", "", "q\\r", "x\x00y",
		"..\\a", "a/b/..", "%2e%2e/a", "x\ny", "\xef\xbb\xbfa", "a b", "\xff",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, key string) {
		if !storekit.ValidKey(key) {
			return
		}

		assert.NotEmpty(t, key)
		assert.False(t, strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/"), "slash at an end: %q", key)
		assert.False(t, strings.ContainsAny(key, "\\\x00"), "backslash or NUL: %q", key)

		for element := range strings.SplitSeq(key, "/") {
			assert.NotContains(t, []string{"", ".", ".."}, element, "element of %q", key)
		}
	})
}
