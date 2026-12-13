package resolver_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// FuzzNormalizeID holds the key of an id to what the relay and a writer both rely on: the plain normalisation is the
// identity, the trimming and lowering one gives a key only for valid UTF-8, the key is valid UTF-8 with no space around
// it and no upper case, and normalising a key again changes nothing.
func FuzzNormalizeID(f *testing.F) {
	for _, seed := range []string{
		"", "user-1", " User-1 ", "\tUSER\n", "İstanbul", "ǅ", "ß", " x ", " A ",
		"XX", "ax",
		"\xff", "a\xffb", "Σ", "ΑΣ", "K", "İİ", strings.Repeat("A", 600),
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, id string) {
		if len(id) > 4096 {
			t.Skip()
		}

		plain, ok := resolver.NormalizeID(resolver.NormalizeNone, id)
		assert.True(t, ok)
		assert.Equal(t, id, plain, "no normalisation changes the id")

		key, ok := resolver.NormalizeID(resolver.NormalizeTrimLower, id)
		assert.Equal(t, utf8.ValidString(id), ok, "a key exists exactly for valid UTF-8: %q", id)

		if !ok {
			assert.Empty(t, key)

			return
		}

		assert.True(t, utf8.ValidString(key), "key %q is not valid UTF-8", key)
		assert.Equal(t, strings.TrimSpace(key), key, "key %q has space around it", key)
		assert.Equal(t, strings.ToLower(key), key, "key %q is not lower case", key)

		again, ok := resolver.NormalizeID(resolver.NormalizeTrimLower, key)
		assert.True(t, ok)
		assert.Equal(t, key, again, "normalising the key %q again changes it", key)
	})
}
