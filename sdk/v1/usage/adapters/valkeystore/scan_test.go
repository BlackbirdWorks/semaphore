package valkeystore_test

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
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

			scanner, err := valkeystore.New(server.client, "")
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

// scanRig is a last-use set that a hook changes between the round trips of a scan.
type scanRig struct {
	server fakeServer
	store  *valkeystore.Store
	key    string
	calls  atomic.Int64
}

// newScanRig holds the members (score by member) and runs hook before every ZRANGE with the number of the call.
func newScanRig(t *testing.T, members map[string]int64, hook func(rig *scanRig, call int)) *scanRig {
	t.Helper()

	server := newFake(t)

	scanner, err := valkeystore.New(server.client, "")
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
// one that reads after it never makes a page skip or repeat an entry: the page is the entries after the cursor, or
// the scan fails.
func TestStore_Scan_WritesBetweenTheRoundTrips(t *testing.T) {
	t.Parallel()

	chain := map[string]int64{"p": 1, "q": 2, "c": 3, "x": 4, "y": 5}
	cursorC := store.EncodeCursor("s", 3, "c")

	tests := []struct {
		members   map[string]int64
		hook      func(rig *scanRig, call int)
		name      string
		cursor    string
		wantPages [][]string
		limit     int
	}{
		{
			name: "nothing moves", members: chain, cursor: cursorC, limit: 10,
			hook:      func(*scanRig, int) {},
			wantPages: [][]string{{"x", "y"}},
		},
		{
			name: "an entry before the cursor is removed", members: chain, cursor: cursorC, limit: 10,
			hook: func(rig *scanRig, call int) {
				if call == 1 {
					rig.server.store.DropMember(rig.key, "p")
				}
			},
			wantPages: [][]string{{"x", "y"}},
		},
		{
			name: "an entry is added before the cursor", members: chain, cursor: cursorC, limit: 10,
			hook: func(rig *scanRig, call int) {
				if call == 1 {
					rig.server.store.PutMember(rig.key, "a", 0)
				}
			},
			wantPages: [][]string{{"x", "y"}},
		},
		{
			name: "the cursor entry itself is removed", members: chain, cursor: cursorC, limit: 10,
			hook: func(rig *scanRig, call int) {
				if call == 1 {
					rig.server.store.DropMember(rig.key, "c")
				}
			},
			wantPages: [][]string{{"x", "y"}},
		},
		{
			name: "everything up to the cursor is pruned", limit: 10, cursor: store.EncodeCursor("s", 2, "c"),
			members: map[string]int64{"p": 1, "c": 2, "b": 3},
			hook: func(rig *scanRig, call int) {
				if call == 1 {
					rig.server.store.DropMember(rig.key, "p")
					rig.server.store.DropMember(rig.key, "c")
				}
			},
			wantPages: [][]string{{"b"}},
		},
		{
			name: "entries added before the cursor, then pushed after it, between pages", limit: 1,
			cursor: store.EncodeCursor("s", 2, "c"), members: map[string]int64{"c": 2, "p": 3, "t": 4},
			hook: func(rig *scanRig, call int) {
				switch call {
				case 1:
					rig.server.store.PutMember(rig.key, "a", 1)
					rig.server.store.PutMember(rig.key, "b", 1)
				case 3:
					rig.server.store.PutMember(rig.key, "a", 10)
					rig.server.store.PutMember(rig.key, "b", 10)
				}
			},
			wantPages: [][]string{{"p"}, {"t"}, {"a"}, {"b"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newScanRig(t, tt.members, tt.hook)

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

	cursor := store.EncodeCursor("s", 3, "c")

	_, err := rig.store.Scan(t.Context(), "s", time.Unix(100, 0), store.Page{Cursor: cursor, Limit: 10})
	require.ErrorIs(t, err, valkeystore.ErrScanMoved)

	reader := usage.NewValkey(rig.server.client, usage.WithClock(now))

	_, err = reader.UnusedSince(t.Context(), usage.FlagSet{Name: "s"}, time.Unix(100, 0), usage.Page{Cursor: cursor})
	require.ErrorIs(t, err, usage.ErrStore)
	require.ErrorIs(t, err, usage.ErrScanMoved)
}
