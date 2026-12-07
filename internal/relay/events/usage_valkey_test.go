package events_test

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// A reload that removes the last exporter of usage records, a Valkey exporter, ends the open window to it first: the
// counts are in the store exactly once, they are not written again by the shutdown, and answers served after the
// reload are not counted.
func TestRuntime_UsageWindowEndsToTheValkeyExporterThatLeaves(t *testing.T) {
	t.Parallel()

	store := valkeyfake.Start(t, usageEpoch)

	doc := "version: 2\nconnections:\n" +
		"  store: {type: valkey, addresses: [\"" + store.Addr() + "\"], forceSingleClient: true," +
		" timeouts: {connect: 1s}}\n" +
		"exporters:\n"
	valkeyUsage := "  usage: {kind: valkey, connection: store, eventType: usage, flushInterval: 1h}\n"
	features := "  features: {kind: file, outputDir: " + filepath.Join(t.TempDir(), "features") +
		", format: json, flushInterval: 1h}\n"

	cfg, opts := parseDoc(t, doc+valkeyUsage, nil)
	clk := newUsageClock()
	ledger := usage.NewLedger(clk.Now)

	runtime := newRuntime(t, &events.RuntimeConfig{
		Builder: events.Builder{Secrets: opts}, Usage: ledger, UsageTicks: make(chan time.Time), Now: clk.Now,
	})

	_, err := runtime.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NoError(t, runtime.Start(context.Background(), nil))

	set := ledger.Retain("tenant", 2, slices.Values([]string{"a", "b"}))

	used := usageEpoch().Add(5 * time.Second)
	clk.Set(used)
	set.CountAll()
	set.CountAll()
	set.Count("a")

	clk.Set(usageEpoch().Add(10 * time.Second))

	cfg, _ = parseDoc(t, doc+features, nil)
	_, err = runtime.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	hourStart, dayStart := used.Truncate(time.Hour), used.Truncate(24*time.Hour)
	counts := map[string]int64{"a": 3, "b": 2}
	prefix := valkeyexporter.DefaultKeyPrefix + ":v1:{tenant}:"

	want := map[string]valkeyfake.Entry{
		prefix + "h:" + hourStart.Format("2006-01-02T15"): {
			Hash: counts, ExpireAt: hourStart.Add(time.Hour + usagefold.DefaultHourlyRetention).Unix(),
		},
		prefix + "d:" + dayStart.Format("2006-01-02"): {
			Hash: counts, ExpireAt: dayStart.Add(24*time.Hour + usagefold.DefaultDailyRetention).Unix(),
		},
		prefix + "last": {
			ZSet:     map[string]int64{"a": used.Unix(), "b": used.Unix()},
			ExpireAt: usageEpoch().Add(usagefold.DefaultLastUsedRetention).Unix(),
		},
	}

	assert.Equal(t, want, withoutMarker(t, store.Snapshot()), "the counts reached the Valkey exporter that left, once")
	assert.False(t, ledger.Enabled())

	// answers served with no exporter of usage records are not counted, and the shutdown writes nothing again
	clk.Set(usageEpoch().Add(20 * time.Second))
	set.CountAll()

	_, err = runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Equal(t, want, withoutMarker(t, store.Snapshot()), "nothing was written twice")
}

// withoutMarker removes the idempotency marker that each transaction of the Valkey exporter writes, after it checked
// that there is exactly one and that it expires.
func withoutMarker(t *testing.T, snap map[string]valkeyfake.Entry) map[string]valkeyfake.Entry {
	t.Helper()

	out := make(map[string]valkeyfake.Entry, len(snap))
	markers := 0

	for key, entry := range snap {
		if strings.Contains(key, "}:m:") {
			markers++

			assert.NotZero(t, entry.ExpireAt, "the marker expires")

			continue
		}

		out[key] = entry
	}

	assert.Equal(t, 1, markers, "one marker for the one transaction")

	return out
}
