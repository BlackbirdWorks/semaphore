package valkey_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	adapter "github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkey"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
)

// TestStore_ScanPageCost: a page ships O(limit) members from the server however many flags share the cursor's second,
// also when the cursor flag was used again (gone from its place) between two pages.
func TestStore_ScanPageCost(t *testing.T) {
	t.Parallel()

	const (
		ties  = 5000
		limit = 100
		// per page: limit+1 entries and one guard entry, plus one entry per probe of the search for a cursor flag
		// that moved (log2 of the ties is below 13)
		budget = 2 * limit
	)

	tests := map[string]struct {
		moveCursor bool
	}{
		"cursor flag in place":   {moveCursor: false},
		"cursor flag used again": {moveCursor: true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)

			store, err := adapter.New(server.client, "")
			require.NoError(t, err)

			keys, err := layout.New("")
			require.NoError(t, err)

			seed := seeder{tb: t, client: server.client, keys: keys}
			stale := day(nowDay-1, 1)

			for i := range ties {
				seed.Add(usage.Flag{FlagSet: "s", Key: fmt.Sprintf("t%04d", i)}, stale, 1)
			}

			before := day(nowDay-1, 12)
			page := usage.Page{Limit: limit}
			seen := 0

			for pages := 0; ; pages++ {
				shipped := server.store.Served()

				res, scanErr := store.Scan(t.Context(), "s", before, page)
				require.NoError(t, scanErr)

				assert.LessOrEqual(t, server.store.Served()-shipped, budget, "page %d ships O(limit) members", pages)

				seen += len(res.Keys)
				if res.Next == "" {
					break
				}

				if tt.moveCursor {
					last := res.Keys[len(res.Keys)-1].Key
					seed.Add(usage.Flag{FlagSet: "s", Key: last}, before, 1)
				}

				page.Cursor = res.Next
			}

			assert.Equal(t, ties, seen, "every flag is listed once")
		})
	}
}
