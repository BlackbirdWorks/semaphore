package redisstore_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// parityRig is one server that the redis exporter wrote to, with both adapters on it.
type parityRig struct {
	viaRedis  *redisstore.Store
	viaValkey *valkeystore.Store
}

func newParityRig(t *testing.T, prefix string) parityRig {
	t.Helper()

	fake := valkeyfake.Start(t, now)
	drivers := parityClients(t, fake.Addr(), prefix)

	rec := func(set, key string, count int64, used time.Time) exporter.ExportableEvent {
		return exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     set,
			Key:         key,
			Count:       count,
			LastUsed:    used,
			WindowStart: used.Add(-time.Minute),
			WindowEnd:   used,
		})
	}

	events := make([]exporter.ExportableEvent, 0, 84)

	for i := range 40 {
		events = append(events,
			rec("main", fmt.Sprintf("flag-%02d", i), int64(i+1), day(nowDay-1, 9+i%3)),
			rec("main", fmt.Sprintf("tie-%02d", i), 1, day(nowDay-2, 4)),
		)
	}

	events = append(events,
		rec("main", flagCheckout, 5, day(nowDay-1, 9)), rec("main", flagCheckout, 7, day(nowDay-1, 10)),
		rec("odd set {}", "x", 2, day(nowDay-1, 9)), rec("other", "beta", 100, day(nowDay, 2)),
	)

	require.NoError(t, drivers.exporter.Export(t.Context(), events))

	viaRedis, err := redisstore.New(drivers.viaRedis, redisstore.WithKeyPrefix(prefix))
	require.NoError(t, err)

	viaValkey, err := valkeystore.New(drivers.viaValkey, valkeystore.WithKeyPrefix(prefix))
	require.NoError(t, err)

	return parityRig{viaRedis: viaRedis, viaValkey: viaValkey}
}

// TestStore_ParityWithValkeyAdapter: what the redis exporter wrote reads back the same through the redis adapter and
// through the valkey adapter, for every method of the store and every shape of its arguments.
func TestStore_ParityWithValkeyAdapter(t *testing.T) {
	t.Parallel()

	from, until := day(nowDay-3, 0), day(nowDay+1, 0)

	counts := map[string]struct {
		keys []string
		res  usage.Granularity
	}{
		"hours of named flags":       {res: usage.Hour, keys: []string{flagCheckout, "flag-03", realGhost}},
		"hours of the whole set":     {res: usage.Hour},
		"days of named flags":        {res: usage.Day, keys: []string{flagCheckout, "flag-39"}},
		"days of the whole set":      {res: usage.Day},
		"days of no flag in the set": {res: usage.Day, keys: []string{realGhost}},
	}

	for _, prefix := range []string{"", "acme"} {
		rig := newParityRig(t, prefix)

		for _, set := range []string{"main", "odd set {}", "other", "unknown"} {
			for name, tt := range counts {
				t.Run(fmt.Sprintf("counts/%q/%s/%s", prefix, set, name), func(t *testing.T) {
					t.Parallel()

					got, gotErr := rig.viaRedis.Counts(t.Context(), set, tt.res, from, until, tt.keys)
					want, wantErr := rig.viaValkey.Counts(t.Context(), set, tt.res, from, until, tt.keys)
					require.NoError(t, gotErr)
					require.NoError(t, wantErr)
					assert.Equal(t, want, got)
				})
			}

			for _, keys := range [][]string{nil, {flagCheckout, realGhost, "flag-07"}} {
				t.Run(fmt.Sprintf("last used/%q/%s/%d keys", prefix, set, len(keys)), func(t *testing.T) {
					t.Parallel()

					got, gotErr := rig.viaRedis.LastUsed(t.Context(), set, keys)
					want, wantErr := rig.viaValkey.LastUsed(t.Context(), set, keys)
					require.NoError(t, gotErr)
					require.NoError(t, wantErr)
					assert.Equal(t, want, got)
				})
			}

			t.Run(fmt.Sprintf("scan/%q/%s", prefix, set), func(t *testing.T) {
				t.Parallel()

				for _, limit := range []int{0, 1, 7, 1000} {
					got, want := scanAll(t, rig.viaRedis, set, limit), scanAll(t, rig.viaValkey, set, limit)
					assert.Equal(t, want, got, "limit %d", limit)
				}
			})
		}
	}
}

// scanAll lists every page of the unused flags before the day, as lists of keys with their last use.
func scanAll(t *testing.T, scanner usage.Store, set string, limit int) [][]usage.KeyLastUsed {
	t.Helper()

	var pages [][]usage.KeyLastUsed

	page := usage.Page{Limit: limit}

	for len(pages) < 1000 {
		res, err := scanner.Scan(t.Context(), set, day(nowDay, 0), page)
		require.NoError(t, err)

		pages = append(pages, res.Keys)

		if res.Next == "" {
			break
		}

		page.Cursor = res.Next
	}

	return pages
}
