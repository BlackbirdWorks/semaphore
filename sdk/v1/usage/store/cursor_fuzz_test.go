package store_test

import (
	"encoding/base64"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// FuzzParseCursor: a cursor that the encoder made is read back whole when its key is within the bound the stores keep
// (a flag set and a time of any value), one that was made for another flag set is refused, and a text that a client
// forged is [store.ErrInvalidPage] or a position that encodes to a cursor that reads back to the same position; no
// text, however long or odd, makes it do more than that.
func FuzzParseCursor(f *testing.F) {
	for _, seed := range []struct {
		set, key, forged string
		at               int64
	}{
		{"set", "a:b/c é", "", 4102444800},
		{"set", "k", store.EncodeCursor("set", 5, "k"), 5},
		{"a#b", "x#y", store.EncodeCursor("other", 5, "k"), math.MinInt64},
		{"", "", "", math.MaxInt64},
		{"set", strings.Repeat("k", 1024), strings.Repeat("A", store.MaxCursorLen+1), 0},
		{"set", "k", base64.RawURLEncoding.EncodeToString([]byte("zz:1:k")), -1},
		{"set", "k", base64.RawURLEncoding.EncodeToString([]byte("a:99999999999999999999:k")), 1},
		{"set", "k", base64.RawStdEncoding.EncodeToString([]byte("a:1:\xff\xfe")), 1},
		{"set", "k", "!!!", 1}, {"set", "k", "=", 1}, {"set", "k", "AAAA\n", 1},
	} {
		f.Add(seed.set, seed.key, seed.forged, seed.at)
	}

	f.Fuzz(func(t *testing.T, set, key, forged string, at int64) {
		if len(key) <= 1024 {
			cursor := store.EncodeCursor(set, at, key)
			require.LessOrEqual(t, len(cursor), store.MaxCursorLen, "a cursor that a store hands out is read back")

			gotAt, gotKey, err := store.ParseCursor(set, cursor)
			require.NoError(t, err)
			assert.Equal(t, at, gotAt)
			assert.Equal(t, key, gotKey)

			_, _, err = store.ParseCursor(set+"x", cursor)
			require.ErrorIs(t, err, store.ErrInvalidPage, "a cursor of another flag set")
		}

		if forged == "" {
			return // the first page: the callers check
		}

		gotAt, gotKey, err := store.ParseCursor(set, forged)
		if err != nil {
			require.ErrorIs(t, err, store.ErrInvalidPage)

			return
		}

		assert.LessOrEqual(t, len(forged), store.MaxCursorLen)

		again, againKey, err := store.ParseCursor(set, store.EncodeCursor(set, gotAt, gotKey))
		require.NoError(t, err)
		assert.Equal(t, gotAt, again)
		assert.Equal(t, gotKey, againKey)
	})
}
