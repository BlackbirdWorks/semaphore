//go:build docker

package valkeystore_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// The flag set and the unseen flag of the round trip.
const (
	realSet   = "default"
	realGhost = "ghost"
)

// prefixOf gives each test its own key prefix on a shared real server, so that a case starts on an empty store.
func prefixOf(t *testing.T) string {
	t.Helper()

	return "t:" + strings.NewReplacer("/", ":", " ", "_").Replace(t.Name())
}

// realStore makes a store of the adapter on a real server, with the seeder that writes the way the exporter does.
func realStore(option func() valkey.ClientOption) func(t *testing.T) (usage.Store, usagetest.Seeder) {
	return func(t *testing.T) (usage.Store, usagetest.Seeder) {
		t.Helper()

		client, err := valkey.NewClient(option())
		require.NoError(t, err)
		t.Cleanup(client.Close)

		prefix := prefixOf(t)

		store, err := valkeystore.New(client, valkeystore.WithKeyPrefix(prefix))
		require.NoError(t, err)

		keys, err := layout.New(prefix)
		require.NoError(t, err)

		return store, seeder{tb: t, client: client, keys: keys}
	}
}

func TestStore_ContractRealValkey(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)
	usagetest.RunStoreContract(t, realStore(srv.ValkeyOption))
}

func TestStore_ContractRealCluster(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartCluster(t)
	usagetest.RunStoreContract(t, realStore(srv.ValkeyOption))
}

// TestRoundTrip_Real writes with the relay's exporter and reads back with the client on the adapter, on a real server
// and on a real cluster.
func TestRoundTrip_Real(t *testing.T) {
	t.Parallel()

	servers := map[string]func(t *testing.T) *segmenttest.Server{
		"single": func(t *testing.T) *segmenttest.Server {
			t.Helper()

			return segmenttest.StartServer(t, segmenttest.ValkeyImage)
		},
		"cluster": func(t *testing.T) *segmenttest.Server {
			t.Helper()

			return segmenttest.StartCluster(t)
		},
	}

	for name, start := range servers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			roundTrip(t, start(t))
		})
	}
}

func roundTrip(t *testing.T, srv *segmenttest.Server) {
	t.Helper()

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

	exp := &valkeyexporter.Exporter{
		Dial:            func() (valkey.Client, error) { return valkey.NewClient(srv.ValkeyOption()) },
		KeyPrefix:       prefixOf(t),
		HourlyRetention: usagefold.DefaultHourlyRetention,
		DailyRetention:  usagefold.DefaultDailyRetention,
		Now:             now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{
		rec(realSet, "checkout", 5, yesterday(9)),
		rec(realSet, "checkout", 7, yesterday(10)),
		rec(realSet, "legacy", 3, yesterday(9)),
		rec("other", "beta", 100, today(2)),
	}))

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)
	t.Cleanup(client.Close)

	backend, err := valkeystore.New(client, valkeystore.WithKeyPrefix(prefixOf(t)))
	require.NoError(t, err)

	reader := usage.New(backend, usage.WithClock(now))

	totals, err := reader.FlagsFrom(t.Context(), yesterday(0),
		usage.FlagSet{Name: realSet}, usage.Flag{FlagSet: "other", Key: "beta"})
	require.NoError(t, err)
	require.Len(t, totals, 3)
	assert.Equal(t, []int64{12, 3, 100}, []int64{totals[0].Count, totals[1].Count, totals[2].Count})
	assert.Equal(t, "checkout", totals[0].Flag.Key)

	last, err := reader.LastUsed(t.Context(),
		usage.Flag{FlagSet: realSet, Key: "checkout"}, usage.Flag{FlagSet: realSet, Key: realGhost})
	require.NoError(t, err)
	assert.Equal(t, yesterday(10), last[0].At)
	assert.False(t, last[1].Seen)

	never, err := reader.NeverUsed(t.Context(),
		usage.Flag{FlagSet: realSet, Key: "checkout"}, usage.Flag{FlagSet: realSet, Key: realGhost})
	require.NoError(t, err)
	assert.Equal(t, []usage.Flag{{FlagSet: realSet, Key: realGhost}}, never)

	page, err := reader.UnusedSince(t.Context(), usage.FlagSet{Name: realSet}, today(0), usage.Page{})
	require.NoError(t, err)
	assert.Len(t, page.Flags, 2)
}

// today is the instant at the given hour of the day of now, in UTC.
func today(hour int) time.Time {
	return now().Truncate(24 * time.Hour).Add(time.Duration(hour) * time.Hour)
}
