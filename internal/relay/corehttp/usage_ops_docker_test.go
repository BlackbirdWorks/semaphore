//go:build docker

package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// TestUsageOps_RealValkeyEqualsPublicReader runs the whole path against a real server: evaluations on the main port,
// the end of the window, the flush of the valkey exporter, then the ops API and a reader built apart by usage.New
// answer the same.
func TestUsageOps_RealValkeyEqualsPublicReader(t *testing.T) {
	t.Parallel()

	store := startValkey(t)

	clk := &usageClock{}
	clk.at(0)

	ticks := make(chan time.Time)

	rig := buildV2(t, &v2Options{
		flags: loadtest.ManyFlagsYAML(4),
		connections: "  usagestore: {type: valkey, addresses: [\"" + store.address + "\"], forceSingleClient: true," +
			" timeouts: {connect: 2s}}\n",
		usage: &usageOptions{
			now: clk.Now, ticks: ticks,
			more: "  valkeyusage: {kind: valkey, connection: usagestore, eventType: usage, keyPrefix: " +
				opsUsagePrefix + ", flushInterval: 100ms}\n",
		},
	}, func(_ string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
		return exporter.NewManager[events.Event]([]exporter.Config{cfg}, 0, logger)
	})
	usageRig := &usageRig{v2: rig, clk: clk, ticks: ticks}

	clk.at(time.Second)

	for range 3 {
		require.Equal(t, http.StatusOK, usageRig.single(t, firstFlag))
	}

	usageRig.single(t, "flag-1")

	clk.at(time.Minute)

	before := rig.core.Usage().Stats().Drains

	select {
	case ticks <- usageEpoch().Add(time.Minute):
	case <-time.After(waitBound):
		require.FailNow(t, "the window did not end")
	}

	require.Eventually(t, func() bool { return rig.core.Usage().Stats().Drains > before }, waitBound, time.Millisecond)

	own := usage.NewValkey(store.client, usage.WithKeyPrefix(opsUsagePrefix), usage.WithClock(clk.Now))

	from, until := usageEpoch(), usageEpoch().Add(time.Hour)
	query := "?from=" + from.Format(time.RFC3339) + "&to=" + until.Format(time.RFC3339)

	// the flush is asynchronous: wait for the store to hold both flags, then compare every answer
	var want usage.Window

	require.Eventually(t, func() bool {
		got, readErr := own.FlagsBetween(t.Context(), from, until, usage.FlagSet{Name: setName})
		want = got

		return readErr == nil && len(got.Totals) == 2
	}, waitBound, 10*time.Millisecond, "the flush wrote the counts")

	wantCounts := map[string]int64{}
	for _, total := range want.Totals {
		wantCounts[total.Flag.Key] = total.Count
	}

	assert.Equal(t, map[string]int64{firstFlag: 3, "flag-1": 1}, wantCounts)

	status, body := opsGet(t, rig.opsURL, opsUsageFlags+query, adminKey)
	require.Equal(t, http.StatusOK, status, body)

	var totals struct {
		Counts     map[string]int64 `json:"counts"`
		Resolution string           `json:"resolution"`
		Partial    bool             `json:"partial"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &totals, jsonkit.Lenient()))
	assert.Equal(t, wantCounts, totals.Counts)
	assert.Equal(t, string(want.Resolution), totals.Resolution)
	assert.Equal(t, want.Partial, totals.Partial)

	lastSeen, err := own.LastUsed(t.Context(), usage.FlagSet{Name: setName})
	require.NoError(t, err)

	wantLast := map[string]time.Time{}
	for _, entry := range lastSeen {
		wantLast[entry.Flag.Key] = entry.At
	}

	status, body = opsGet(t, rig.opsURL, opsUsageLast, adminKey)
	require.Equal(t, http.StatusOK, status, body)

	var last struct {
		LastUsed map[string]time.Time `json:"lastUsed"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &last, jsonkit.Lenient()))
	assert.Equal(t, wantLast, last.LastUsed)

	known := make([]string, 0, 4)
	for i := range 4 {
		known = append(known, fmt.Sprintf("flag-%d", i))
	}

	knownFlags := make([]usage.Flag, len(known))
	for i, key := range known {
		knownFlags[i] = usage.Flag{FlagSet: setName, Key: key}
	}

	neverFlags, err := own.NeverUsed(t.Context(), knownFlags...)
	require.NoError(t, err)

	wantNever := make([]string, len(neverFlags))
	for i, flag := range neverFlags {
		wantNever[i] = flag.Key
	}

	status, body = opsGet(t, rig.opsURL, opsUsageUnused+"?since="+usageEpoch().Format(time.RFC3339), adminKey)
	require.Equal(t, http.StatusOK, status, body)

	var unused struct {
		Flags []struct {
			Flag      string `json:"flag"`
			NeverUsed bool   `json:"neverUsed"`
		} `json:"flags"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &unused, jsonkit.Lenient()))

	never := make([]string, 0, len(unused.Flags))

	for _, flag := range unused.Flags {
		require.True(t, flag.NeverUsed, flag.Flag)

		never = append(never, flag.Flag)
	}

	assert.Equal(t, wantNever, never)
}
