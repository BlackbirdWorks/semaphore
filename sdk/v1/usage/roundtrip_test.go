package usage_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

func rec(set, key string, count int64, used time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(set, key, count, used, used.Add(-time.Minute), used)
}

func roundTripRecords() []*exporter.UsageEvent {
	return []*exporter.UsageEvent{
		rec("default", "checkout", 5, at(14, 23, 30)),
		rec("default", "checkout", 7, at(15, 0, 10)),
		rec("default", "checkout", 11, at(15, 14, 5)),
		rec("default", "checkout", 7, at(16, 2, 0)),
		rec("default", "legacy", 3, at(15, 9, 0)),
		rec("other", "beta", 100, at(15, 9, 0)),
	}
}

// TestRoundTrip writes with the exporter and reads back with usage.NewValkey on the same fake server.
func TestRoundTrip(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, now)
	dial := func() (valkey.Client, error) {
		return valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
	}

	exp := &valkeyexporter.Exporter{
		Dial: dial, HourlyRetention: valkeyexporter.DefaultHourlyRetention,
		DailyRetention: valkeyexporter.DefaultDailyRetention, Now: now,
	}
	t.Cleanup(func() { _ = exp.Close() })

	for _, record := range roundTripRecords() {
		require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{record}))
	}

	client, err := dial()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	uc := usage.NewValkey(client, usage.WithClock(now))

	totals, err := uc.FlagsFrom(t.Context(), at(15, 0, 0), usage.FlagSet{Name: "default"}, usage.Flag{FlagSet: "other", Key: "beta"})
	require.NoError(t, err)
	assert.Equal(t, []int64{25, 3, 100}, []int64{totals[0].Count, totals[1].Count, totals[2].Count})
	assert.Equal(t, "checkout", totals[0].Flag.Key)

	daily, err := uc.FlagsDaily(t.Context(), usage.Flag{FlagSet: "default", Key: "checkout"})
	require.NoError(t, err)

	byDay := map[time.Time]int64{}
	for _, bucket := range daily[0].Buckets {
		byDay[bucket.Start] += bucket.Count
	}

	assert.Equal(t, int64(5), byDay[at(14, 0, 0)])
	assert.Equal(t, int64(18), byDay[at(15, 0, 0)])
	assert.Equal(t, int64(7), byDay[at(16, 0, 0)])

	last, err := uc.LastUsed(t.Context(), usage.Flag{FlagSet: "default", Key: "checkout"}, usage.Flag{FlagSet: "default", Key: "ghost"})
	require.NoError(t, err)
	assert.Equal(t, at(16, 2, 0), last[0].At)
	assert.False(t, last[1].Seen)

	other, err := uc.FlagsFrom(t.Context(), at(15, 0, 0), usage.FlagSet{Name: "default"})
	require.NoError(t, err)
	assert.Len(t, other, 2, "flag sets do not mix")
}
