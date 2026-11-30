package corehttp_test

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/controlsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
)

// bigStatus is a runtime of n flag sets with flagsPerSet flags each; every 500th flag set is degraded.
func bigStatus(count, flagsPerSet int) *flagruntime.Status {
	status := &flagruntime.Status{
		Snapshot: 2, Generation: 1,
		FlagSets: make(map[string]*flagruntime.FlagSetStatus, count),
		Objects:  map[string]*flagruntime.ObjectStatus{"o": {Name: "o", State: flagruntime.ObjectOK}},
	}

	for i := range count {
		state := flagruntime.StateServing
		if i%500 == 0 {
			state = flagruntime.StateDegraded
		}

		name := fmt.Sprintf("set-%05d", i)
		status.FlagSets[name] = &flagruntime.FlagSetStatus{Name: name, State: state, Flags: flagsPerSet}
	}

	return status
}

func collector(current *flagruntime.Status) *corehttp.ConfigCollector {
	return corehttp.NewConfigCollector(&fixedSource{status: relaycore.Status{
		Source: controlsource.Status{Runtime: current},
	}})
}

// TestConfigCollector_SeriesCount pins that the series of a scrape follow the problems and never the flags,
// that the series by name are capped, and that a runtime is summarised once however often it is scraped.
func TestConfigCollector_SeriesCount(t *testing.T) {
	t.Parallel()

	// 5 gauges + 3 reloads + 3 flag set counts + 5 object counts + 2 rejected + 2 present + 5 states + 1 age + 3
	// dynamic segment counts + 1 summary counter + 4 unknown fields + 19 reader rejections + 1 encoded bytes + 2 state
	// writer + 1 refresh waiting + 4 query gauges + 2 query counters = 63
	const (
		baseSeries = 63
		// namedCap is the cap on the series by name of one kind, as the help of semaphore_resource_status says.
		namedCap = 100
	)

	manyBad := bigStatus(1, 1)

	for i := range 300 {
		name := fmt.Sprintf("bad-%03d", i)
		manyBad.FlagSets[name] = &flagruntime.FlagSetStatus{Name: name, State: flagruntime.StatePending}
	}

	tests := []struct {
		status      *flagruntime.Status
		name        string
		wantSeries  int
		wantSummary float64
	}{
		// 5000 sets: ten are degraded, so ten named series
		{name: "one flag per set", status: bigStatus(5000, 1), wantSeries: baseSeries + 10, wantSummary: 1},
		{name: "thousand flags per set", status: bigStatus(5000, 1000), wantSeries: baseSeries + 10, wantSummary: 1},
		{name: "no flag sets", status: bigStatus(0, 0), wantSeries: baseSeries, wantSummary: 1},
		{name: nameNoRuntime, wantSeries: baseSeries, wantSummary: 0},
		{name: "named series capped", status: manyBad, wantSeries: baseSeries + namedCap, wantSummary: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			col := collector(tt.status)

			assert.Equal(t, tt.wantSeries, testutil.CollectAndCount(col))

			for range 3 {
				assert.InDelta(t, tt.wantSummary, summariesBuilt(t, col), 0)
			}
		})
	}
}

// TestConfigCollector_EncodedBytes pins the gauge of the stored encodings: the sum over the objects of the generation,
// a gauge without labels, 0 when there is no runtime.
func TestConfigCollector_EncodedBytes(t *testing.T) {
	t.Parallel()

	withObjects := bigStatus(0, 0)
	withObjects.Objects["a"] = &flagruntime.ObjectStatus{Name: "a", State: flagruntime.ObjectOK, EncodedBytes: 1000}
	withObjects.Objects["b"] = &flagruntime.ObjectStatus{Name: "b", State: flagruntime.ObjectOK, EncodedBytes: 234}

	tests := []struct {
		status *flagruntime.Status
		name   string
		want   string
	}{
		{name: "objects of the generation", status: withObjects, want: "1234"},
		{name: "no encoding", status: bigStatus(0, 0), want: "0"},
		{name: nameNoRuntime, want: "0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			col := collector(tt.status)

			expected := "# HELP semaphore_config_encoded_bytes Bytes held by the stored encodings of object and array " +
				"variation values in the running generation, each flags object counted once.\n" +
				"# TYPE semaphore_config_encoded_bytes gauge\nsemaphore_config_encoded_bytes " + tt.want + "\n"

			require.NoError(t, testutil.CollectAndCompare(
				col, strings.NewReader(expected), "semaphore_config_encoded_bytes"))
		})
	}
}

// NewConfigCollectorSharing: the readiness and the metrics summarise a runtime once between them. The readiness
// summarises the first runtime; a collector that shares it counts that summary too, a separate one does not.
func TestNewConfigCollectorSharing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		share     bool
		wantBuilt float64
	}{
		{name: nameShared, share: true, wantBuilt: 2},
		{name: "separate", share: false, wantBuilt: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := &fakeStatus{}
			src.set(runtimeStatus(1, 1, serving(), nil))

			ready := corehttp.NewReadiness(src)
			col := corehttp.NewConfigCollector(src)

			if tt.share {
				col = corehttp.NewConfigCollectorSharing(src, ready)
			}

			code, _ := ready.Ready()
			require.Equal(t, http.StatusOK, code)

			// the next runtime is met by the collector only
			src.set(runtimeStatus(2, 2, serving(), nil))

			assert.InDelta(t, tt.wantBuilt, summariesBuilt(t, col), 0)
		})
	}
}

// TestConfigCollector_StateWriter pins the series of the writer of the cache directory: the snapshots that wait, and
// the objects visited so far.
func TestConfigCollector_StateWriter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantWaiting string
		wantIndexed string
		writer      relaycore.StateWriterStats
	}{
		{name: "no cache directory", wantWaiting: "0", wantIndexed: "0"},
		{
			name:        "a write made",
			writer:      relaycore.StateWriterStats{Waiting: 2, Indexed: 40},
			wantWaiting: "2",
			wantIndexed: "40",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			col := corehttp.NewConfigCollector(&fixedSource{work: relaycore.WorkStats{StateWriter: tt.writer}})

			expected := "# HELP semaphore_config_state_objects_indexed_total Objects visited to find the content the " +
				"runtime holds, when the cache directory is written: about one per object of the manifest and write.\n" +
				"# TYPE semaphore_config_state_objects_indexed_total counter\n" +
				"semaphore_config_state_objects_indexed_total " + tt.wantIndexed + "\n" +
				"# HELP semaphore_config_state_snapshots_waiting Snapshots of the manifest that wait for the engine " +
				"before the cache directory is written. A number that keeps growing means the engine stalls.\n" +
				"# TYPE semaphore_config_state_snapshots_waiting gauge\n" +
				"semaphore_config_state_snapshots_waiting " + tt.wantWaiting + "\n"

			require.NoError(t, testutil.CollectAndCompare(col, strings.NewReader(expected),
				"semaphore_config_state_objects_indexed_total", "semaphore_config_state_snapshots_waiting"))
		})
	}
}

// A relay with a cache directory writes what it serves once the engine applied the content, and counts the objects it
// visited for that: the two objects of the first generation (the flags and the flag sets).
func TestConfigCollector_StateWriterOfACore(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cacheDir: filepath.Join(t.TempDir(), "state")})

	require.Eventually(
		t,
		func() bool { return rig.core.WorkStats().StateWriter.Indexed > 0 },
		waitBound,
		time.Millisecond,
	)

	assert.Equal(t, relaycore.StateWriterStats{Waiting: 0, Indexed: 2}, rig.core.WorkStats().StateWriter)
}

// The requests a connection refused because of its limit are a counter by connection.
func TestConfigCollector_RefusedRequests(t *testing.T) {
	t.Parallel()

	limits := []relaycore.RequestLimitStatus{
		{Connection: "a", MaxPerSecond: 5, Refused: 3}, {Connection: "b", MaxPerSecond: 1},
	}
	col := corehttp.NewConfigCollector(&fixedSource{status: relaycore.Status{RequestLimits: limits}})

	expected := "# HELP semaphore_connection_requests_refused_total Requests of a connection that were not made " +
		"because its maxRequestsPerSecond was reached, by connection.\n" +
		"# TYPE semaphore_connection_requests_refused_total counter\n" +
		"semaphore_connection_requests_refused_total{connection=\"a\"} 3\n" +
		"semaphore_connection_requests_refused_total{connection=\"b\"} 0\n"

	require.NoError(t, testutil.CollectAndCompare(col, strings.NewReader(expected),
		"semaphore_connection_requests_refused_total"))
}
