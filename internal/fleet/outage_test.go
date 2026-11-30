package fleet_test

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	// flakyExporter is the exporter whose endpoint fails for a while, steadyFile and steadyHook the two exporters of the
	// same relay that must not feel it.
	flakyExporter = "flaky"
	steadyFile    = "steady-file"
	steadyHook    = "steady-hook"
	// batchSize is the maxEventInMemory of the exporters: a flush is triggered by that many events.
	batchSize = 64
	// pauseStep is how far the clock of the flaky exporter moves to end the pause that follows a failed flush: longer
	// than any pause (the longest is the maximum back-off of the exporter, 30 seconds by default).
	pauseStep = time.Hour
	// outageContexts is the contexts of each flag set that a pass evaluates.
	outageContexts = 1
	// heapRoom is the growth of the live heap of the process, in bytes, that the traffic of the outage may cause besides
	// the events that the flaky exporter keeps (connections, buffers). It is the same for one pass and for four, which
	// is what the test checks. heapPerEvent is what an event kept by the exporter may cost: an event
	// is about a kilobyte, four times that is the margin of its queue entry and its copies. heapPerRequest is what the
	// test itself keeps for each event of the outage: its key in the list of the events that it sent and in the list
	// that the healthy webhook received, about 64 bytes each, with the margin of the allocator. An exporter that
	// retained the events that it dropped would cost a kilobyte each, four times that bound.
	heapRoom       = 4 << 20
	heapPerEvent   = 4 << 10
	heapPerRequest = 256
)

// stepClock is the clock of the manager of the flaky exporter: it stands still until the test moves it, so a pause that
// follows a failed flush ends when the test says and not when the machine is slow.
type stepClock struct {
	offset atomic.Int64
}

func (c *stepClock) Now() time.Time {
	return clocktest.Instant().Add(time.Duration(c.offset.Load()))
}

func (c *stepClock) advance(step time.Duration) { c.offset.Add(int64(step)) }

// Modes of the endpoint of the flaky exporter.
const (
	modeUp int32 = iota
	modeError
	modeRefuse
)

// flakyEndpoint is the webhook of the flaky exporter: the test sets its mode, and it keeps what it received.
type flakyEndpoint struct {
	srv  *httptest.Server
	got  []string
	mode atomic.Int32
	// failed counts the requests that it answered with an error or by closing the connection.
	failed atomic.Int64
	// served counts the requests that it took.
	served atomic.Int64
	mu     sync.Mutex
}

func newFlakyEndpoint(t *testing.T) *flakyEndpoint {
	t.Helper()

	endpoint := &flakyEndpoint{}
	endpoint.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch endpoint.mode.Load() {
		case modeError:
			endpoint.failed.Add(1)

			_, _ = io.Copy(io.Discard, r.Body)

			w.WriteHeader(http.StatusInternalServerError)

			return
		case modeRefuse:
			endpoint.failed.Add(1)

			hijacker, ok := w.(http.Hijacker)
			if !ok {
				return
			}

			conn, _, err := hijacker.Hijack()
			if err == nil {
				_ = conn.Close()
			}

			return
		}

		var body struct {
			Events []struct {
				Key     string `json:"key"`
				UserKey string `json:"userKey"`
			} `json:"events"`
		}

		if json.NewDecoder(r.Body).Decode(&body) != nil {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		endpoint.mu.Lock()
		for _, e := range body.Events {
			endpoint.got = append(endpoint.got, e.Key+"|"+e.UserKey)
		}
		endpoint.mu.Unlock()
		endpoint.served.Add(1)
	}))

	t.Cleanup(endpoint.srv.Close)

	return endpoint
}

// received is a copy of the events that the endpoint took.
func (e *flakyEndpoint) received() []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	return slices.Clone(e.got)
}

// exporterMetric reads the value of the series of the exporter of a counter, from the text that /metrics serves.
func exporterMetric(t *testing.T, base, name, exporterName, reason string) uint64 {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/metrics", http.NoBody)
	require.NoError(t, err)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	series := regexp.MustCompile(
		`(?m)^` + name + `\{exporter="` + regexp.QuoteMeta(
			exporterName,
		) + `",kind="[a-z]+",reason="` + reason + `"\} (\d+)$`,
	)

	match := series.FindSubmatch(body)
	if match == nil {
		return 0 // a counter that was never incremented has no series
	}

	value, err := strconv.ParseUint(string(match[1]), 10, 64)
	require.NoError(t, err)

	return value
}

// outageRow is one row of the outage test.
type outageRow struct {
	name string
	// mode is how the endpoint fails.
	mode int32
	// queueLimit is the limit of events that the manager of the flaky exporter keeps, 0 for its default.
	queueLimit int64
	// outagePasses is the passes of traffic during the outage.
	outagePasses int
}

// TestE2E_FleetEvents_FailingExporter runs the fleet with one exporter whose endpoint fails for a while, and then
// recovers. While it fails, the other exporters of the relay lose nothing and flush as they always do, the requests are
// all served, and the exporter keeps its events (the default of retry.onExhausted) up to the limit of its queue; past
// the limit it drops, and what it drops is counted in its status and in /metrics, and is exactly what is missing at its
// endpoint. After the recovery it delivers what it kept. The clock of its manager is a step clock, and nothing sleeps.
func TestE2E_FleetEvents_FailingExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines and the heap of the process

	const limit = 100

	tests := []outageRow{
		{name: "the endpoint answers 500, the queue is not full", mode: modeError, outagePasses: 1},
		{name: "the endpoint refuses connections, the queue is not full", mode: modeRefuse, outagePasses: 1},
		{
			name:         "the endpoint answers 500, the queue limit is reached",
			mode:         modeError,
			queueLimit:   limit,
			outagePasses: 4,
		},
		{
			name: "the endpoint refuses connections, the queue limit is reached", mode: modeRefuse,
			queueLimit: limit, outagePasses: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines and the heap of the process

			runOutage(t, &tt)
		})
	}
}

// outageManager builds the managers of the relay: the flaky exporter gets the step clock, the queue limit of the row
// and a handoff that waits for room (the flush that makes it ends at once), the others are the default.
func outageManager(clk *stepClock, queueLimit int64) events.NewManagerFunc {
	return func(name string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
		if name == flakyExporter {
			cfg.Now = clk.Now
			cfg.MaxQueuedEvents = queueLimit
		}

		return exporter.NewManager[events.Event](
			[]exporter.Config{cfg},
			0,
			logger,
			exporter.WithFlushWaitBudget(time.Minute),
		)
	}
}

// runOutage runs one row.
func runOutage(t *testing.T, tt *outageRow) {
	t.Helper()

	baseline := runtime.NumGoroutine()
	size := sizeFromEnv(t)

	flt, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: size, Seed: seed, TrackEvents: true})
	require.NoError(t, err)

	store := openFile(t)
	pub, err := s3publish.New(
		store.api, &s3publish.Config{Bucket: store.bucket, Channel: channel, Connection: connection},
	)
	require.NoError(t, err)

	_, err = publish(t.Context(), pub, flt, fleet.First)
	require.NoError(t, err)

	flaky, steady := newFlakyEndpoint(t), newFlakyEndpoint(t)
	steadyDir, trackDir := t.TempDir(), t.TempDir()

	doc := fleet.Bootstrap(store.connection, pub.ManifestKey(), channel) +
		"exporters:\n" +
		"  " + flakyExporter + ": {kind: webhook, endpointUrl: {fromEnv: FLEET_FLAKY}, flushInterval: 1h, " +
		"maxEventInMemory: " + strconv.Itoa(batchSize) + ", retry: {maxAttempts: 1}}\n" +
		"  " + steadyHook + ": {kind: webhook, endpointUrl: {fromEnv: FLEET_STEADY}, flushInterval: 1h, " +
		"maxEventInMemory: " + strconv.Itoa(batchSize) + "}\n" +
		"  " + steadyFile + ": {kind: file, outputDir: " + fmt.Sprintf("%q", steadyDir) +
		", format: json, flushInterval: 1h, maxEventInMemory: " + strconv.Itoa(batchSize) + "}\n" +
		"  " + trackingExporter + ": {kind: file, eventType: tracking, outputDir: " + fmt.Sprintf("%q", trackDir) +
		", format: json, flushInterval: 1h, maxEventInMemory: " + strconv.Itoa(batchSize) + "}\n"
	env := map[string]string{"FLEET_FLAKY": flaky.srv.URL, "FLEET_STEADY": steady.srv.URL}
	clk := &stepClock{}

	rel, err := relay.StartDocumentWithManager(doc, func(name string) (string, bool) {
		v, ok := env[name]

		return v, ok
	}, &relay.Options{Listen: true, ReadySeconds: readySeconds}, nil, outageManager(clk, tt.queueLimit))
	require.NoError(t, err)

	transport := &http.Transport{MaxIdleConnsPerHost: 1}
	drv := &eventDriver{
		client: &http.Client{Transport: transport}, base: rel.BaseURL, trigger: make(chan struct{}),
		gate: make(chan struct{}), at: 1 << 62,
	}

	close(drv.gate) // there is no reload in this run: the last evaluation of a pass is not held

	var (
		want    []string
		tracked int
	)

	pass := 0
	sendPass := func() int {
		pass++

		got, tr, passErr := drv.pass(t.Context(), flt.Sets, outageContexts, pass)
		require.NoError(t, passErr, "requests of the pass failed")

		want = append(want, got...)
		tracked += tr

		return len(got)
	}

	// the traffic before the outage: everything is delivered as usual
	flaky.mode.Store(modeUp)

	offered := sendPass()
	t.Logf("%d feature events in a pass", offered)
	requireSettled(t, rel, offered, tracked)

	// the first pass warmed what the relay keeps for the flag sets that it evaluated (the caches of the queries): the
	// growth that the outage causes is measured from here
	heapBefore := heapNow()

	snapshot := rel.Status().Events
	before := *statusOf(t, &snapshot, flakyExporter)

	assert.EqualValues(t, offered, before.Handed, "handed before the outage")
	assert.Zero(t, before.FlushFailures, "no failed flush before the outage")
	assert.Less(t, before.Queued, int64(batchSize), "the flaky exporter flushed every full batch")

	// the outage
	flaky.mode.Store(tt.mode)

	outageStart := offered

	for range tt.outagePasses {
		offered += sendPass()
	}

	outage := offered - outageStart
	if tt.queueLimit > 0 {
		require.Greater(t, int64(outage), tt.queueLimit, "the outage sends more events than the queue holds")
	}

	requireSettled(t, rel, offered, tracked)

	status := rel.Status().Events
	flakyStatus := statusOf(t, &status, flakyExporter)

	// the flaky exporter keeps what it had and what came during the outage, up to the limit of its queue, and drops
	// the rest; it tried once, and its pause ends only when the step clock moves
	wantKept := before.Queued + int64(outage)
	wantDropped := uint64(0)

	if tt.queueLimit > 0 {
		wantKept = tt.queueLimit
		wantDropped = uint64(before.Queued + int64(outage) - tt.queueLimit)
	}

	assert.EqualValues(t, offered, flakyStatus.Handed, "handed to the flaky exporter")
	assert.Equal(t, before.Exported, flakyStatus.Exported, "nothing is exported during the outage")
	assert.Equal(t, wantKept, flakyStatus.Queued, "events kept by the flaky exporter")
	assert.Equal(t, wantDropped, flakyStatus.Dropped.Overflow, "events dropped by overflow during the outage")
	assert.Equal(t, wantDropped, flakyStatus.Dropped.Total(), "no other drop")
	assert.EqualValues(t, 1, flakyStatus.FlushFailures, "one failed flush: the pause has not ended")
	assert.EqualValues(t, 1, flaky.failed.Load(), "one request reached the endpoint")
	assert.Equal(t, events.StateRunning, flakyStatus.State)

	assert.Equal(t, wantDropped, exporterMetric(t, rel.BaseURL, "semaphore_exporter_dropped_events_total",
		flakyExporter, "overflow"), "the drops that /metrics shows")

	// the other exporters are whole: every event handed, nothing dropped, every full batch flushed
	for _, name := range []string{steadyHook, steadyFile} {
		exp := statusOf(t, &status, name)
		assert.EqualValues(t, exp.Handed, offered, name+" handed")
		assert.Zero(t, exp.Dropped.Total(), name+" dropped")
		assert.Zero(t, exp.FlushFailures, name+" failed flushes")
		assert.Less(t, exp.Queued, int64(batchSize), name+" holds less than a batch: every full batch was flushed")
		assert.EqualValues(t, exp.Exported, int64(offered)-exp.Queued, name+" exported")
	}

	// memory is bounded: the heap with the outage is no larger than the room of the caches, whatever the passes
	growth := int64(heapNow()) - int64(heapBefore)
	t.Logf("growth of the live heap during the outage: %d bytes", growth)
	assert.Less(t, growth, int64(heapRoom)+wantKept*heapPerEvent+int64(outage)*heapPerRequest,
		"growth of the live heap during the outage")

	// recovery: the endpoint answers again, the pause ends, and the next events flush everything that was kept
	flaky.mode.Store(modeUp)
	clk.advance(pauseStep)

	offered += sendPass()

	require.Eventually(t, func() bool {
		current := rel.Status().Events
		exp := statusOf(t, &current, flakyExporter)

		return exp.Handed == uint64(offered) && exp.Queued < batchSize
	}, settleBound, settleTick, "the flaky exporter delivers what it kept")

	status = rel.Status().Events
	flakyStatus = statusOf(t, &status, flakyExporter)

	settledDrops := flakyStatus.Dropped.Total()

	// the events that arrive while the queue is still full, before the first flush of the recovery made room, are
	// dropped too: a queue below its limit drops nothing at all
	if tt.queueLimit == 0 {
		assert.Zero(t, flakyStatus.Dropped.Total(), "no drop after the recovery")
	} else {
		assert.GreaterOrEqual(t, flakyStatus.Dropped.Total(), wantDropped, "the drops of the outage are kept")
	}

	assert.EqualValues(t, int64(offered)-int64(flakyStatus.Dropped.Total())-flakyStatus.Queued, flakyStatus.Exported,
		"handed = exported + dropped + queued")
	assert.Equal(
		t,
		flakyStatus.Dropped.Total(),
		exporterMetric(t, rel.BaseURL, "semaphore_exporter_dropped_events_total",
			flakyExporter, "overflow"),
		"the drops that /metrics shows, once the recovery settled",
	)

	rel.Close()
	transport.CloseIdleConnections()

	// the end: everything handed is at its sink, or is counted as dropped
	status = rel.Status().Events
	flakyStatus = statusOf(t, &status, flakyExporter)

	dropped := flakyStatus.Dropped.Total()

	assert.Zero(t, flakyStatus.Queued, "the drain delivered the rest")
	assert.Equal(t, dropped, flakyStatus.Dropped.Overflow, "every drop is an overflow")
	assert.Equal(t, settledDrops, dropped, "the drain dropped nothing more")
	assert.Equal(t, uint64(offered)-dropped, flakyStatus.Exported, "exported at the end")

	slices.Sort(want)

	steadyGot := steady.received()
	slices.Sort(steadyGot)
	assert.Equal(t, want, steadyGot, "the steady webhook got every event once")

	fileGot := jsonLines(t, steadyDir)
	slices.Sort(fileGot)
	assert.Equal(t, want, fileGot, "the steady file got every event once")

	flakyGot := flaky.received()
	slices.Sort(flakyGot)
	assert.Len(t, flakyGot, offered-int(dropped), "the events missing at the flaky endpoint are the drops")
	assert.Len(t, slices.Compact(slices.Clone(flakyGot)), len(flakyGot), "no event twice at the flaky endpoint")
	assert.Empty(t, unknownIn(want, flakyGot), "the flaky endpoint got only events that were sent")
	assert.Len(t, jsonLines(t, trackDir), tracked, "tracking events")

	flaky.srv.Close()
	steady.srv.Close()

	settle(t, baseline)
}

// requireSettled waits until the exporters were handed all the events that the passes sent, and the exporters that are
// healthy flushed every full batch: the dispatcher hands events over in the background.
func requireSettled(t *testing.T, rel *relay.Relay, offered, tracked int) {
	t.Helper()

	require.Eventually(t, func() bool {
		snapshot := rel.Status().Events

		for _, name := range []string{flakyExporter, steadyHook, steadyFile} {
			if statusOf(t, &snapshot, name).Handed != uint64(offered) {
				return false
			}
		}

		return statusOf(t, &snapshot, trackingExporter).Handed == uint64(tracked)
	}, settleBound, settleTick, "the events of the passes are handed to every exporter")

	require.Eventually(t, func() bool {
		snapshot := rel.Status().Events

		for _, name := range []string{steadyHook, steadyFile} {
			if statusOf(t, &snapshot, name).Queued >= batchSize {
				return false
			}
		}

		return true
	}, settleBound, settleTick, "the steady exporters flush every full batch")
}

// unknownIn returns the events that are in got and not in want: the events of the flaky endpoint were all sent.
func unknownIn(want, got []string) []string {
	known := make(map[string]struct{}, len(want))
	for _, e := range want {
		known[e] = struct{}{}
	}

	var unknown []string

	for _, e := range got {
		if _, ok := known[e]; !ok {
			unknown = append(unknown, e)
		}
	}

	return unknown
}
