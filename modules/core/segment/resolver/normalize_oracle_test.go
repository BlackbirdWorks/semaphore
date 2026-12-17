package resolver_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// oracleNormalizeID is NormalizeID before the ASCII fast path.
func oracleNormalizeID(id string) (string, bool) {
	if !utf8.ValidString(id) {
		return "", false
	}

	return strings.ToLower(strings.TrimSpace(id)), true
}

func TestNormalizeIDMatchesOldImplementation(t *testing.T) {
	t.Parallel()

	ids := make([]string, 0, 3000)
	ids = append(ids, []string{
		"", " ", "a", "A", " a", "a ", "a b", "\ta\n", "\v", "\f", "\r", "a\x00", "\x00", "\x7f", "user-1", "User-1",
		"user_1", "İ", "ß", "ſ", "K", "K", "ǅ", "Σ", "ΑΣ", "é", "É", "\u0085", "a\u0085", " a", "a ",
		" a ", "\xff", "a\xff", "\xffa", "\xc3", "a\xc3\xa9", " \xff ", strings.Repeat("a", 100000),
		strings.Repeat("a", 100000) + "B", strings.Repeat("a", 100000) + "é", strings.Repeat("a", 100000) + "\xff",
		" " + strings.Repeat("a", 100000), strings.Repeat("a", 100000) + " ",
	}...)

	// every id of up to three pieces of a mixed alphabet
	alphabet := []string{"", "a", "Z", " ", "\t", "\n", "-", "é", "İ", "K", "K", "\xff", "\u0085", " "}
	for _, one := range alphabet {
		for _, two := range alphabet {
			for _, three := range alphabet {
				ids = append(ids, one+two+three)
			}
		}
	}

	for _, id := range ids {
		wantKey, wantOK := oracleNormalizeID(id)
		key, ok := resolver.NormalizeID(resolver.NormalizeTrimLower, id)

		assert.Equal(t, wantOK, ok, "ok of %q", id)
		assert.Equal(t, wantKey, key, "key of %q", id)

		plain, ok := resolver.NormalizeID(resolver.NormalizeNone, id)
		assert.True(t, ok)
		assert.Equal(t, id, plain)
	}
}
