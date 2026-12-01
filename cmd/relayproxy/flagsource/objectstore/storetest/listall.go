package storetest

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

// ListAll lists every page of a prefix, and checks that no page is longer than the limit and that the keys come sorted.
func ListAll(t *testing.T, store objectstore.Lister, prefix string, limit int) []string {
	t.Helper()

	var (
		keys  []string
		token string
	)

	for range 100 {
		page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefix, Token: token, Limit: limit})
		require.NoError(t, err)
		assert.LessOrEqual(t, len(page.Entries), limit)

		for _, entry := range page.Entries {
			keys = append(keys, entry.Key)
		}

		if page.Next == "" {
			require.True(t, slices.IsSorted(keys), "the keys of the pages are sorted")

			return keys
		}

		token = page.Next
	}

	require.FailNow(t, "the listing does not end")

	return nil
}
