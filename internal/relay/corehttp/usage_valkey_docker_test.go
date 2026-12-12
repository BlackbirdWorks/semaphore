//go:build docker

package corehttp_test

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
)

const firstFlag = "flag-0"

// hashOf reads a hash of the store as integers; ok is false until the key exists.
func hashOf(client valkey.Client, key string) (map[string]int64, bool) {
	out, err := client.Do(context.Background(), client.B().Hgetall().Key(key).Build()).AsIntMap()
	if err != nil || len(out) == 0 {
		return nil, false
	}

	return out, true
}

// TestUsage_ValkeyExporterWritesBuckets runs the real chain: answers of every route, the window, the exporter entry of
// kind valkey, a real server. The buckets and the last-use set hold the counts of the answers, and the client spans of
// the writes are recorded.
func TestUsage_ValkeyExporterWritesBuckets(t *testing.T) {
	t.Parallel()

	store := startValkey(t)

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	clk := &usageClock{}
	clk.at(0)

	ticks := make(chan time.Time)

	opts := &v2Options{
		flags:  loadtest.ManyFlagsYAML(6),
		tracer: provider,
		connections: "  usagestore: {type: valkey, addresses: [\"" + store.address + "\"], forceSingleClient: true," +
			" timeouts: {connect: 2s}}\n",
		usage: &usageOptions{
			now: clk.Now, ticks: ticks,
			more: "  valkeyusage: {kind: valkey, connection: usagestore, eventType: usage, keyPrefix: e2e, " +
				"flushInterval: 100ms}\n",
		},
	}

	rig := buildV2(t, opts, func(_ string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
		return exporter.NewManager[events.Event]([]exporter.Config{cfg}, 0, logger)
	})
	usageRig := &usageRig{v2: rig, clk: clk, ticks: ticks}

	list := bulkList(firstFlag, "flag-2", "flag-4")

	// an OFREP single evaluation of flag-0 three times, then a bulk 200 and five bulk 304
	clk.at(time.Second)

	for range 3 {
		require.Equal(t, http.StatusOK, usageRig.single(t, firstFlag))
	}

	status, header, _ := bulkPost(t, rig, tenantKey, list, "")
	require.Equal(t, http.StatusOK, status)

	tag := header.Get("ETag")

	clk.at(5 * time.Second)

	for range 5 {
		status, _, _ = bulkPost(t, rig, tenantKey, list, tag)
		require.Equal(t, http.StatusNotModified, status)
	}

	// end the window: the records go to the exporter, which writes them at its next flush
	clk.at(time.Minute)

	before := rig.core.Usage().Stats().Drains

	select {
	case ticks <- usageEpoch().Add(time.Minute):
	case <-time.After(waitBound):
		require.FailNow(t, "the window did not end")
	}

	require.Eventually(t, func() bool { return rig.core.Usage().Stats().Drains > before }, waitBound, time.Millisecond)

	client := store.client
	// the records are used five seconds after the epoch: their buckets are the hour and the day of that instant
	usedAt := usageEpoch().Add(5 * time.Second)
	hourStart, dayStart := usedAt.Truncate(time.Hour), usedAt.Truncate(24*time.Hour)
	hourKey := "e2e:" + layout.Version + ":{tenant}:h:" + hourStart.Format("2006-01-02T15")
	dayKey := "e2e:" + layout.Version + ":{tenant}:d:" + dayStart.Format(time.DateOnly)
	lastKey := "e2e:" + layout.Version + ":{tenant}:last"

	wantCounts := map[string]int64{firstFlag: 9, "flag-2": 6, "flag-4": 6}

	require.Eventually(t, func() bool {
		got, ok := hashOf(client, dayKey)

		return ok && assert.ObjectsAreEqual(wantCounts, got)
	}, waitBound, 10*time.Millisecond, "the daily bucket holds the counts of every route")

	hourly, _ := hashOf(client, hourKey)
	assert.Equal(t, wantCounts, hourly)

	last, err := client.Do(t.Context(), client.B().Zrange().Key(lastKey).Min("0").Max("-1").Withscores().Build()).
		AsZScores()
	require.NoError(t, err)

	gotLast := map[string]int64{}
	for _, member := range last {
		gotLast[member.Member] = int64(member.Score)
	}

	usedSec := usageEpoch().Add(5 * time.Second).Unix()
	assert.Equal(t, map[string]int64{firstFlag: usedSec, "flag-2": usedSec, "flag-4": usedSec}, gotLast)

	expire := func(key string) int64 {
		at, expErr := client.Do(t.Context(), client.B().Expiretime().Key(key).Build()).AsInt64()
		require.NoError(t, expErr)

		return at
	}

	assert.Equal(t, hourStart.Add(time.Hour+7*24*time.Hour).Unix(), expire(hourKey))
	assert.Equal(t, dayStart.Add(24*time.Hour+30*24*time.Hour).Unix(), expire(dayKey))
	assert.Equal(t, usageEpoch().Add(time.Minute+usagefold.DefaultLastUsedRetention).Unix(), expire(lastKey))

	// the client span of the writes: named by commands, holding no flag name and no key
	clientSpans := func() []sdktrace.ReadOnlySpan {
		var out []sdktrace.ReadOnlySpan

		for _, span := range sink.Ended() {
			if strings.Contains(span.InstrumentationScope().Name, "valkey") {
				out = append(out, span)
			}
		}

		return out
	}

	// valkey-go makes one client span for a pipelined batch, named by its commands
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(clientSpans(), func(span sdktrace.ReadOnlySpan) bool {
			return strings.Contains(span.Name(), "HINCRBY")
		})
	}, waitBound, 10*time.Millisecond, "a client span for the pipelined flush")

	for _, span := range clientSpans() {
		for _, attr := range span.Attributes() {
			assert.NotContains(
				t,
				attr.Value.String(),
				"flag-",
				"no flag key in the attribute %s of %s",
				attr.Key,
				span.Name(),
			)
			assert.NotContains(
				t,
				attr.Value.String(),
				"e2e:",
				"no store key in the attribute %s of %s",
				attr.Key,
				span.Name(),
			)
		}
	}
}
