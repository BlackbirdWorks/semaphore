package redisstore_test

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// usagetestCursor is a cursor of the flag set "s" that names a member.
func usagetestCursor() string { return store.EncodeCursor("s", 3, "c") }

// TestStore_ScanPageCost: a page ships O(limit) members from the server however many flags share the cursor's second,
// also when the cursor flag was used again (gone from its place) between two pages.
func TestStore_ScanPageCost(t *testing.T) {
	t.Parallel()

	const (
		ties  = 3000
		limit = 100
		// per page: limit+1 entries and one guard entry, plus one entry per probe of the search for a cursor flag
		// that moved (log2 of the ties is below 13)
		budget = 2 * limit
	)

	for _, moveCursor := range []bool{false, true} {
		t.Run(fmt.Sprintf("cursor flag used again %t", moveCursor), func(t *testing.T) {
			t.Parallel()

			server := newFake(t)

			scanner, err := redisstore.New(server.client, "")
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

				res, scanErr := scanner.Scan(t.Context(), "s", before, page)
				require.NoError(t, scanErr)

				assert.LessOrEqual(t, server.store.Served()-shipped, budget, "page %d ships O(limit) members", pages)

				seen += len(res.Keys)
				if res.Next == "" {
					break
				}

				if moveCursor {
					seed.Add(usage.Flag{FlagSet: "s", Key: res.Keys[len(res.Keys)-1].Key}, before, 1)
				}

				page.Cursor = res.Next
			}

			assert.Equal(t, ties, seen, "every flag is listed once")
		})
	}
}

// scanRig is a last-use set that a hook changes between the round trips of a scan.
type scanRig struct {
	server fakeServer
	store  *redisstore.Store
	key    string
	calls  atomic.Int64
}

// newScanRig holds the members (score by member) and runs hook before every ZRANGE with the number of the call.
func newScanRig(t *testing.T, members map[string]int64, hook func(rig *scanRig, call int)) *scanRig {
	t.Helper()

	server := newFake(t)

	scanner, err := redisstore.New(server.client, "")
	require.NoError(t, err)

	keys, err := layout.New("")
	require.NoError(t, err)

	rig := &scanRig{server: server, store: scanner, key: keys.LastKey("s")}

	for member, score := range members {
		server.store.PutMember(rig.key, member, score)
	}

	server.store.Before("ZRANGE", func() { hook(rig, int(rig.calls.Add(1))) })

	return rig
}

// walk lists the pages from the cursor of the first, until the list ends or a page fails.
func (r *scanRig) walk(t *testing.T, cursor string, limit int) ([][]string, error) {
	t.Helper()

	var pages [][]string

	for len(pages) < 10 {
		res, err := r.store.Scan(t.Context(), "s", time.Unix(100, 0), store.Page{Cursor: cursor, Limit: limit})
		if err != nil {
			return pages, failed(err)
		}

		keys := make([]string, len(res.Keys))
		for i, entry := range res.Keys {
			keys[i] = entry.Key
		}

		pages = append(pages, keys)

		if res.Next == "" {
			return pages, nil
		}

		cursor = res.Next
	}

	return pages, nil
}

// TestStore_Scan_WritesBetweenTheRoundTrips: a write that lands between the round trip that finds the cursor and the
// one that reads after it never makes a page skip or repeat an entry.
func TestStore_Scan_WritesBetweenTheRoundTrips(t *testing.T) {
	t.Parallel()

	chain := map[string]int64{"p": 1, "q": 2, "c": 3, "x": 4, "y": 5}

	tests := map[string]struct {
		members   map[string]int64
		change    func(rig *scanRig)
		cursor    string
		wantPages [][]string
		limit     int
	}{
		"nothing moves": {
			members: chain, cursor: usagetestCursor(), limit: 10, change: func(*scanRig) {},
			wantPages: [][]string{{"x", "y"}},
		},
		"an entry before the cursor is removed": {
			members: chain, cursor: usagetestCursor(), limit: 10,
			change:    func(rig *scanRig) { rig.server.store.DropMember(rig.key, "p") },
			wantPages: [][]string{{"x", "y"}},
		},
		"an entry is added before the cursor": {
			members: chain, cursor: usagetestCursor(), limit: 10,
			change:    func(rig *scanRig) { rig.server.store.PutMember(rig.key, "a", 0) },
			wantPages: [][]string{{"x", "y"}},
		},
		"the cursor entry itself is removed": {
			members: chain, cursor: usagetestCursor(), limit: 10,
			change:    func(rig *scanRig) { rig.server.store.DropMember(rig.key, "c") },
			wantPages: [][]string{{"x", "y"}},
		},
		"everything up to the cursor is pruned": {
			members: map[string]int64{"p": 1, "c": 2, "b": 3}, cursor: store.EncodeCursor("s", 2, "c"), limit: 10,
			change: func(rig *scanRig) {
				rig.server.store.DropMember(rig.key, "p")
				rig.server.store.DropMember(rig.key, "c")
			},
			wantPages: [][]string{{"b"}},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := newScanRig(t, tt.members, func(rig *scanRig, call int) {
				if call == 1 {
					tt.change(rig)
				}
			})

			pages, err := rig.walk(t, tt.cursor, tt.limit)
			require.NoError(t, err)
			assert.Equal(t, tt.wantPages, pages)
		})
	}
}

// TestStore_Scan_NeverSettles: a set that changes before every read cannot be paged exactly. The scan fails with
// ErrScanMoved, which a retry may cure, and never returns a page that may skip entries; through the usage client the
// error is a store error.
func TestStore_Scan_NeverSettles(t *testing.T) {
	t.Parallel()

	rig := newScanRig(t, map[string]int64{"p": 1, "q": 2, "c": 3, "x": 4, "y": 5}, func(rig *scanRig, call int) {
		rig.server.store.PutMember(rig.key, "z"+strconv.Itoa(call), 0)
	})

	cursor := usagetestCursor()

	_, err := rig.store.Scan(t.Context(), "s", time.Unix(100, 0), store.Page{Cursor: cursor, Limit: 10})
	require.ErrorIs(t, err, store.ErrScanMoved)

	reader := usage.New(rig.store, usage.WithClock(now))

	_, err = reader.UnusedSince(t.Context(), usage.FlagSet{Name: "s"}, time.Unix(100, 0), usage.Page{Cursor: cursor})
	require.ErrorIs(t, err, usage.ErrStore)
	require.ErrorIs(t, err, usage.ErrScanMoved)
}
