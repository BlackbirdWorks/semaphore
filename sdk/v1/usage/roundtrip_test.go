package usage_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// The flag set and the flag of most rows.
const (
	setDefault  = "default"
	keyCheckout = "checkout"
)

func rec(set, key string, count int64, used time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     set,
		Key:         key,
		Count:       count,
		LastUsed:    used,
		WindowStart: used.Add(-time.Minute),
		WindowEnd:   used,
	})
}

func roundTripRecords() []*exporter.UsageEvent {
	return []*exporter.UsageEvent{
		rec(setDefault, keyCheckout, 5, at(14, 23, 30)),
		rec(setDefault, keyCheckout, 7, at(15, 0, 10)),
		rec(setDefault, keyCheckout, 11, at(15, 14, 5)),
		rec(setDefault, keyCheckout, 7, at(16, 2, 0)),
		rec(setDefault, "legacy", 3, at(15, 9, 0)),
		rec("other", "beta", 100, at(15, 9, 0)),
	}
}

// TestRoundTrip writes with the exporter and reads back through the Valkey adapter on the same fake server.
func TestRoundTrip(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, now)
	dial := func() (valkey.Client, error) {
		return valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
	}

	exp := &valkeyexporter.Exporter{
		Dial: dial, HourlyRetention: usagefold.DefaultHourlyRetention,
		DailyRetention: usagefold.DefaultDailyRetention, Now: now,
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	for _, record := range roundTripRecords() {
		require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{record}))
	}

	client, err := dial()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	reader := usage.New(backend, usage.WithClock(now))
	beta := usage.Flag{FlagSet: "other", Key: "beta"}

	totals, err := reader.FlagsFrom(t.Context(), at(15, 0, 0), usage.FlagSet{Name: setDefault}, beta)
	require.NoError(t, err)
	assert.Equal(t, []int64{25, 3, 100}, []int64{totals[0].Count, totals[1].Count, totals[2].Count})
	assert.Equal(t, keyCheckout, totals[0].Flag.Key)

	daily, err := reader.FlagsDaily(t.Context(), usage.Flag{FlagSet: setDefault, Key: keyCheckout})
	require.NoError(t, err)

	byDay := map[time.Time]int64{}
	for _, bucket := range daily[0].Buckets {
		byDay[bucket.Start] += bucket.Count
	}

	assert.Equal(t, int64(5), byDay[at(14, 0, 0)])
	assert.Equal(t, int64(18), byDay[at(15, 0, 0)])
	assert.Equal(t, int64(7), byDay[at(16, 0, 0)])

	ghost := usage.Flag{FlagSet: setDefault, Key: "ghost"}

	last, err := reader.LastUsed(t.Context(), usage.Flag{FlagSet: setDefault, Key: keyCheckout}, ghost)
	require.NoError(t, err)
	assert.Equal(t, at(16, 2, 0), last[0].At)
	assert.False(t, last[1].Seen)

	other, err := reader.FlagsFrom(t.Context(), at(15, 0, 0), usage.FlagSet{Name: setDefault})
	require.NoError(t, err)
	assert.Len(t, other, 2, "flag sets do not mix")
}
