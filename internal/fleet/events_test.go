package fleet_test

import (
	"bufio"
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	// evalPasses is the number of passes of each worker: the reload is published during the first, so the second one
	// is served by the new generation, and every (flag, context) is evaluated once in each pass.
	evalPasses = 2
	// maxLine bounds a line of an exported file.
	maxLine = 1 << 20
	// featureExporter and trackingExporter are the names of the exporters of the relay.
	featureExporter  = "feature"
	trackingExporter = "tracking"
	// trackingName is the name of the tracking events of the test.
	trackingName = "checkout"
	// publicSet is the flag set without API keys, and publicFlag its flag.
	publicSet  = "public"
	publicFlag = "public-flag"
	// collectorPath takes the events of the providers.
	collectorPath = "/v1/data/collector"
	// refusedFlagEvents are the events of flags that are not public that a caller without a key sends: the policy
	// refuses them. keylessTracking are its tracking events, which have no flag key and are accepted, and publicEvents
	// its events of the public flag.
	refusedFlagEvents = 3
	keylessTracking   = 4
	publicEvents      = 2
	// fullContexts bounds the contexts that the full size evaluates: the events are counted one by one.
	fullContexts = 2
)

// eventSink is where an exporter of the relay writes, and how the test reads it back.
type eventSink struct {
	env    map[string]string
	logger *slog.Logger
	// read returns the events that the sink received as "flag|user", once the relay is stopped.
	read func(t *testing.T) []string
	// release ends the sink.
	release func()
	// section is the exporters entry of the bootstrap file.
	section string
	// connections is more connections of the bootstrap file, as YAML lines indented by two spaces.
	connections string
	// maxQueued is the most events that the exporter of the sink may hold queued while the traffic runs (0: no
	// bound): the driver waits for it, for a sink that is slower than the relay.
	maxQueued int64
	// retained, when it is not zero, is the most events that the sink can give back (the emulator keeps no more): the
	// events that it returns are then a part of those that were sent, at least that many, and the accounting of the
	// relay side stays exact.
	retained int
	// want is the number of events that the sink must hold once the relay stopped; a queue that is read back reads at
	// least that many, then stops at the first read that returns nothing more.
	want int
}

// lockedBuffer is a buffer that the goroutines of the relay write to.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

// events returns the "event" attribute of the lines that the log exporter wrote.
func (l *lockedBuffer) events(t *testing.T) []string {
	t.Helper()

	l.mu.Lock()
	defer l.mu.Unlock()

	var out []string

	scanner := bufio.NewScanner(bytes.NewReader(l.buf.Bytes()))
	scanner.Buffer(nil, maxLine)

	for scanner.Scan() {
		var line struct {
			Event string `json:"event"`
		}

		require.NoError(t, jsonv2.Unmarshal(scanner.Bytes(), &line, jsonkit.Lenient()))

		if line.Event != "" {
			out = append(out, line.Event)
		}
	}

	require.NoError(t, scanner.Err())

	return out
}

// jsonLines reads the events of the files below dir (one JSON object per line) as "flag|user".
func jsonLines(t *testing.T, dir string) []string {
	t.Helper()

	files, err := filepath.Glob(filepath.Join(dir, "*"))
	require.NoError(t, err)

	out := make([]string, 0, len(files))

	for _, name := range files {
		data, readErr := os.ReadFile(name)
		require.NoError(t, readErr)

		out = append(out, eventIDs(t, bytes.NewReader(data))...)
	}

	return out
}

func eventIDs(t *testing.T, r io.Reader) []string {
	t.Helper()

	var out []string

	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, maxLine)

	for scanner.Scan() {
		var event struct {
			Key     string `json:"key"`
			UserKey string `json:"userKey"`
		}

		require.NoError(t, jsonv2.Unmarshal(scanner.Bytes(), &event, jsonkit.Lenient()))

		out = append(out, event.Key+"|"+event.UserKey)
	}

	require.NoError(t, scanner.Err())

	return out
}

func fileSink(t *testing.T) *eventSink {
	t.Helper()

	dir := t.TempDir()

	return &eventSink{
		section: "{kind: file, outputDir: " + fmt.Sprintf(
			"%q",
			dir,
		) + ", format: json, flushInterval: 1h, maxEventInMemory: 64}",
		read: func(t *testing.T) []string {
			t.Helper()

			return jsonLines(t, dir)
		},
	}
}

func webhookSink(t *testing.T) *eventSink {
	t.Helper()

	var (
		mu  sync.Mutex
		got []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Events []struct {
				Key     string `json:"key"`
				UserKey string `json:"userKey"`
			} `json:"events"`
		}

		if jsonv2.UnmarshalRead(r.Body, &body, jsonkit.Lenient()) != nil {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		mu.Lock()
		for _, e := range body.Events {
			got = append(got, e.Key+"|"+e.UserKey)
		}
		mu.Unlock()
	}))

	return &eventSink{
		section: "{kind: webhook, endpointUrl: {fromEnv: FLEET_HOOK}, flushInterval: 1h, maxEventInMemory: 64}",
		env:     map[string]string{"FLEET_HOOK": srv.URL},
		release: srv.Close,
		read: func(*testing.T) []string {
			mu.Lock()
			defer mu.Unlock()

			return slices.Clone(got)
		},
	}
}

func logSink() *eventSink {
	lines := &lockedBuffer{}

	return &eventSink{
		section: "{kind: log, logFormat: \"{{ .Key}}|{{ .UserKey}}\", flushInterval: 1h, maxEventInMemory: 64}",
		logger:  slog.New(slog.NewJSONHandler(lines, nil)),
		read:    lines.events,
	}
}

// publicFiles is the flag set without API keys: the caller without a key is served by it.
func publicFiles() []fleet.File {
	flags := "" + publicFlag + ": {variations: {on: true, off: false}, defaultRule: {variation: \"on\"}}\n"
	setFile := "name: " + publicSet + "\nflags:\n  - {key: " + fleet.FlagsKey(publicSet) + "}\n"

	return []fleet.File{
		{Key: fleet.FlagsKey(publicSet), Body: []byte(flags)},
		{Key: fleet.FlagSetKey(publicSet), Body: []byte(setFile)},
	}
}

// eventDriver sends the requests of the run and counts them.
type eventDriver struct {
	client  *http.Client
	trigger chan struct{}
	// gate holds the last evaluation of the passes until the reload is served: traffic is left for the new generation.
	gate chan struct{}
	// ready says whether the exporters can take more events (nil: always). The driver waits for it before each
	// evaluation: an exporter that sends a message at a time is slower than the relay is fast, and its queue would
	// overflow and drop, which is what it is meant to do but not what the accounting of this test is about.
	ready func() bool
	base  string
	once  sync.Once
	sent  atomic.Int64
	// ingested sums ingestedContentCount of the answers of the collector.
	ingested atomic.Int64
	// at is the number of requests after which the reload is published.
	at int64
}

// paceTick is the interval at which a driver that waits for its exporters looks again.
const paceTick = 5 * time.Millisecond

// pace waits until the exporters can take more events, or the context ends.
func (d *eventDriver) pace(ctx context.Context) {
	if d.ready == nil || d.ready() {
		return
	}

	ticker := time.NewTicker(paceTick)
	defer ticker.Stop()

	for !d.ready() {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (d *eventDriver) post(ctx context.Context, path, key string, body any) ([]byte, error) {
	data, err := jsonv2.Marshal(body, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encode: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.base+path, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	if key != "" {
		req.Header.Set("X-Api-Key", key)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send: %w", err)
	}

	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, &statusError{Code: resp.StatusCode, Body: raw}
	}

	return raw, nil
}

// collect sends events to the collector and adds the ingested count of the answer.
func (d *eventDriver) collect(ctx context.Context, key string, evs []map[string]any) error {
	raw, err := d.post(ctx, collectorPath, key, map[string]any{"meta": map[string]any{}, "events": evs})
	if err != nil {
		return err
	}

	var out struct {
		Ingested int `json:"ingestedContentCount"`
	}

	err = jsonv2.Unmarshal(raw, &out, jsonkit.Lenient())
	if err != nil {
		return fmt.Errorf("answer: %w", err)
	}

	d.ingested.Add(int64(out.Ingested))

	return nil
}

func (d *eventDriver) tick() {
	if d.sent.Add(1) >= d.at {
		d.once.Do(func() { close(d.trigger) })
	}
}

// featureEvent is a feature event of a provider, for the flag and the user.
func featureEvent(user, flag string) map[string]any {
	return map[string]any{
		"kind": "feature", "contextKind": "user", "userKey": user, "key": flag, "creationDate": clock.Now().Unix(),
		"variation": "on", "value": true, "default": false,
	}
}

// trackingEvent is a tracking event of a provider, for the user.
func trackingEvent(user string) map[string]any {
	return map[string]any{
		"kind": "tracking", "userKey": user, "key": trackingName, "creationDate": clock.Now().Unix(),
		"evaluationContext":    map[string]any{keyTargeting: user},
		"trackingEventDetails": map[string]any{},
	}
}

// evalFlag evaluates one flag once. The gated evaluation waits for the gate first.
func (d *eventDriver) evalFlag(ctx context.Context, apiKey, flagKey string, body any, gated bool) error {
	if gated {
		select {
		case <-d.gate:
		case <-ctx.Done():
		}
	}

	if ctx.Err() != nil {
		return fmt.Errorf("cancelled: %w", ctx.Err())
	}

	d.pace(ctx)

	_, err := d.post(ctx, "/v1/feature/"+flagKey+"/eval", apiKey, body)
	if err != nil {
		return fmt.Errorf("eval %s: %w", flagKey, err)
	}

	d.tick()

	return nil
}

// pass evaluates every flag of the sets for the contexts, once, with a user key that names the pass so that every
// event is unique, and sends one tracking event for each context. It returns the events that it must have produced and
// the number of tracking events.
func (d *eventDriver) pass(ctx context.Context, sets []*fleet.Set, contexts, pass int) ([]string, int, error) {
	var want []string

	tracked := 0

	for _, set := range sets {
		lastContext := min(contexts, len(set.Contexts)) - 1

		for i := range lastContext + 1 {
			evc := &set.Contexts[i]
			user := fmt.Sprintf("%s-p%d", evc.Key, pass)

			for _, flag := range set.Flags {
				gated := pass == evalPasses && i == lastContext && flag == set.Flags[len(set.Flags)-1]

				err := d.evalFlag(ctx, set.APIKey, flag.Key, v1Body(v1Context(user, evc)), gated)
				if err != nil {
					return want, tracked, err
				}

				want = append(want, flag.Key+"|"+user)
			}

			err := d.collect(ctx, set.APIKey, []map[string]any{trackingEvent(user)})
			if err != nil {
				return want, tracked, err
			}

			tracked++
		}
	}

	return want, tracked, nil
}

// keyless sends what a caller without a key may and may not send: events of the public flag and tracking events are
// accepted, events of any other flag are refused. It returns the feature events that are accepted.
func (d *eventDriver) keyless(ctx context.Context, other string) ([]string, error) {
	evs := make([]map[string]any, 0, publicEvents+refusedFlagEvents+keylessTracking)
	want := make([]string, 0, publicEvents)

	for i := range publicEvents {
		user := fmt.Sprintf("pub-user-%d", i)
		evs = append(evs, featureEvent(user, publicFlag))
		want = append(want, publicFlag+"|"+user)
	}

	for i := range refusedFlagEvents {
		evs = append(evs, featureEvent(fmt.Sprintf("refused-%d", i), other))
	}

	for i := range keylessTracking {
		evs = append(evs, trackingEvent(fmt.Sprintf("pub-track-%d", i)))
	}

	return want, d.collect(ctx, "", evs)
}

// queuedOf is the events that the exporter holds, 0 for one that is not in the status.
func queuedOf(st *events.Status, name string) int64 {
	for i := range st.Exporters {
		if st.Exporters[i].Name == name {
			return int64(st.Exporters[i].Queued)
		}
	}

	return 0
}

func statusOf(t *testing.T, st *events.Status, name string) *events.ExporterStatus {
	t.Helper()

	found, ok := findStatus(st, name)
	if !ok {
		require.Fail(t, "no exporter "+name)
	}

	return found
}

// findStatus is the status of the exporter, and false when it is not there. It asserts nothing: a condition that
// runs in a goroutine of its own (Eventually) uses it.
func findStatus(st *events.Status, name string) (*events.ExporterStatus, bool) {
	for i := range st.Exporters {
		if st.Exporters[i].Name == name {
			return &st.Exporters[i], true
		}
	}

	return nil, false
}

// runEvents runs the fleet with exporters and checks the accounting of the events: every evaluation that must give an
// event gave one, exported once, across the flushes by count, a reload during the traffic, and the drain at the stop.
func runEvents(t *testing.T, sink *eventSink) {
	t.Helper()

	baseline := runtime.NumGoroutine()
	size := sizeFromEnv(t)
	contexts := size.Contexts

	if size.Name == fleet.NameFull {
		contexts = fullContexts
	}

	flt, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: size, Seed: seed, TrackEvents: true})
	require.NoError(t, err)

	store := openFile(t)
	extra := publicFiles()

	require.NoError(t, writeGeneration(t.Context(), store, flt, fleet.First, extra...))

	trackDir := t.TempDir()
	doc := fleet.Bootstrap(store.connection)
	doc = strings.Replace(doc, "flagSets:", sink.connections+"flagSets:", 1) +
		"exporters:\n  " + featureExporter + ": " + sink.section + "\n  " + trackingExporter +
		": {kind: file, eventType: tracking, outputDir: " + fmt.Sprintf("%q", trackDir) +
		", format: json, flushInterval: 1h, maxEventInMemory: 64}\n"

	rel, err := relay.StartDocumentWithLogger(doc, func(name string) (string, bool) {
		v, ok := sink.env[name]

		return v, ok
	}, &relay.Options{Listen: true, ReadySeconds: readySeconds}, sink.logger)
	require.NoError(t, err)

	transport := &http.Transport{MaxIdleConnsPerHost: workers}
	drv := &eventDriver{
		client: &http.Client{Transport: transport}, base: rel.BaseURL, trigger: make(chan struct{}),
		gate: make(chan struct{}),
		at:   int64(len(flt.Sets)*min(contexts, size.Contexts)*size.FlagsPerSet) / 2,
	}

	if sink.maxQueued > 0 {
		drv.ready = func() bool {
			status := rel.Status().Events

			return queuedOf(&status, featureExporter) <= sink.maxQueued
		}
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		want    []string
		tracked int
		errs    []error
	)

	stopWorkers := func() {
		wg.Wait()
		transport.CloseIdleConnections()
	}

	nw := min(workers, len(flt.Sets))
	for w := range nw {
		var sets []*fleet.Set

		for i := w; i < len(flt.Sets); i += nw {
			sets = append(sets, flt.Sets[i])
		}

		wg.Go(func() {
			for n := 1; n <= evalPasses; n++ {
				got, tr, passErr := drv.pass(t.Context(), sets, contexts, n)

				mu.Lock()

				want = append(want, got...)
				tracked += tr

				if passErr != nil {
					errs = append(errs, passErr)
				}
				mu.Unlock()
			}
		})
	}

	ended := make(chan struct{})

	go func() {
		wg.Wait()
		close(ended)
	}()

	select {
	case <-drv.trigger:
	case <-ended:
		require.Fail(t, "the workers ended before the reload", "%v", errs)
	}

	// the workers keep sending while the reload is published and served: the counts bracket the swap
	sentBefore := drv.sent.Load()

	require.NoError(t, writeGeneration(t.Context(), store, flt, fleet.Reload, extra...))

	served, err := rel.Refresh(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, served)

	sentAfter := drv.sent.Load()

	close(drv.gate)

	stopWorkers()
	require.Empty(t, errs)

	totalEvals := int64(len(flt.Sets) * min(contexts, size.Contexts) * size.FlagsPerSet * evalPasses)

	assert.GreaterOrEqual(t, sentBefore, drv.at, "the reload was published once the trigger count was reached")
	assert.Less(t, sentAfter, totalEvals, "evaluations were left for after the reload")
	assert.Equal(t, totalEvals, drv.sent.Load(), "every evaluation was sent")
	t.Logf("evaluations sent while the reload was published and served: %d of %d", sentAfter-sentBefore, totalEvals)

	publicWant, err := drv.keyless(t.Context(), flt.Sets[0].Flags[0].Key)
	require.NoError(t, err)

	evaluated := len(want)
	want = append(want, publicWant...)

	rel.Close()
	transport.CloseIdleConnections()

	status := rel.Status().Events
	feature := evaluated + len(publicWant)
	refused := refusedFlagEvents

	sink.want = len(want)
	got := sink.read(t)
	t.Logf(
		"offered feature %d tracking %d refused %d; accepted %d dropped %d; sink %d; flushes %d",
		feature,
		tracked+keylessTracking,
		refused,
		status.Queue.Accepted,
		status.Queue.Dropped.Total(),
		len(got),
		statusOf(t, &status, featureExporter).Flushes,
	)
	slices.Sort(got)
	slices.Sort(want)

	if sink.retained > 0 {
		// a sink that keeps no more than that many events (see eventSink.retained): what it holds is a part of what
		// was sent, no event twice; the exporter side below is still exact
		assert.GreaterOrEqual(t, len(got), min(sink.retained, len(want)), "events that the sink kept")
		assert.Empty(t, unknownIn(want, got), "the sink holds only events that were sent")
		assert.Len(t, slices.Compact(slices.Clone(got)), len(got), "no event twice in the sink")
	} else {
		// the exporters got every event exactly once: the same sorted list, with no event twice
		assert.Equal(t, want, got, "the events that the sink received")
	}

	trackedGot := jsonLines(t, trackDir)
	assert.Len(t, trackedGot, tracked+keylessTracking, "tracking events in the file")
	assert.Len(t, slices.Compact(slices.Sorted(slices.Values(trackedGot))), tracked+keylessTracking,
		"no tracking event twice")

	// the counters of the relay add up to what was sent
	assert.EqualValues(t, feature+tracked+keylessTracking, status.Queue.Accepted, "accepted")
	assert.EqualValues(t, refused, status.Queue.Dropped.NotPublic, "refused by the policy")
	assert.EqualValues(t, refused, status.Queue.Dropped.Total(), "no other drop")
	assert.Equal(t, size.FlagSets*min(contexts, size.Contexts)*size.FlagsPerSet*evalPasses, evaluated,
		"one evaluation per flag, context and pass")
	assert.EqualValues(t, tracked+keylessTracking+len(publicWant), drv.ingested.Load(), "ingested by the collector")

	for _, row := range []struct {
		name string
		want int
	}{{featureExporter, feature}, {trackingExporter, tracked + keylessTracking}} {
		exp := statusOf(t, &status, row.name)
		assert.EqualValues(t, row.want, exp.Handed, row.name+" handed")
		assert.EqualValues(t, row.want, exp.Exported, row.name+" exported")
		assert.Zero(t, exp.FlushFailures, row.name+" failed flushes")
		assert.Zero(t, exp.Dropped.Total(), row.name+" dropped")
		assert.Zero(t, exp.Queued, row.name+" queued")
		assert.Equal(t, events.StateStopped, exp.State, row.name+" state")
	}

	if sink.release != nil {
		sink.release()
	}

	settle(t, baseline, transport)
}

// The event accounting on each exporter that needs no container; the S3 exporter has its own test on the emulator. The
// tests do not run in parallel: each one counts the goroutines of the process before and after the run.

// TestE2E_FleetEvents_FileExporter runs the accounting on the file exporter.
func TestE2E_FleetEvents_FileExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, fileSink(t))
}

// TestE2E_FleetEvents_WebhookExporter runs the accounting on the webhook exporter.
func TestE2E_FleetEvents_WebhookExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, webhookSink(t))
}

// TestE2E_FleetEvents_LogExporter runs the accounting on the log exporter.
func TestE2E_FleetEvents_LogExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, logSink())
}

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
	// heapRoom is the growth of the live heap of the process, in bytes, that is not the events that the flaky exporter
	// keeps: connections and buffers that the traffic of the outage warms. It is a fixed number, the same for one pass
	// and for four, and for any number of events of the outage. heapPerEvent is what an event kept by the exporter may
	// cost: an event is about a kilobyte, four times that is the margin of its queue entry and its copies.
	heapRoom     = 4 << 20
	heapPerEvent = 4 << 10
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

// keyLog is a list of event keys that lives in a file, not in the heap: the test measures the heap of the process, and
// a list of 120000 keys kept in memory would grow with the outage and hide what the relay holds.
type keyLog struct {
	file *os.File
	out  *bufio.Writer
	mu   sync.Mutex
}

func newKeyLog(t *testing.T) *keyLog {
	t.Helper()

	file, err := os.Create(filepath.Join(t.TempDir(), "keys"))
	require.NoError(t, err)

	t.Cleanup(func() { _ = file.Close() })

	return &keyLog{file: file, out: bufio.NewWriter(file)}
}

// add appends keys. It records the failure of a write by dropping the key: the comparison at the end fails then.
func (k *keyLog) add(keys ...string) {
	k.mu.Lock()
	defer k.mu.Unlock()

	for _, key := range keys {
		_, _ = k.out.WriteString(key + "\n")
	}
}

// keys reads the list back, sorted.
func (k *keyLog) keys(t *testing.T) []string {
	t.Helper()

	k.mu.Lock()
	defer k.mu.Unlock()

	require.NoError(t, k.out.Flush())

	data, err := os.ReadFile(k.file.Name())
	require.NoError(t, err)

	out := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(data) == 0 {
		out = nil
	}

	slices.Sort(out)

	return out
}

// flakyEndpoint is the webhook of the flaky exporter: the test sets its mode, and it keeps what it received.
type flakyEndpoint struct {
	srv  *httptest.Server
	got  *keyLog
	mode atomic.Int32
	// failed counts the requests that it answered with an error or by closing the connection.
	failed atomic.Int64
	// served counts the requests that it took.
	served atomic.Int64
}

func newFlakyEndpoint(t *testing.T) *flakyEndpoint {
	t.Helper()

	endpoint := &flakyEndpoint{got: newKeyLog(t)}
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

		if jsonv2.UnmarshalRead(r.Body, &body, jsonkit.Lenient()) != nil {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		for _, e := range body.Events {
			endpoint.got.add(e.Key + "|" + e.UserKey)
		}

		endpoint.served.Add(1)
	}))

	t.Cleanup(endpoint.srv.Close)

	return endpoint
}

// exporterMetric reads the value of the series of the exporter of a counter, from the text that /metrics serves.
func exporterMetric(t *testing.T, base, name, exporterName, reason string) uint64 {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/metrics", http.NoBody)
	require.NoError(t, err)

	resp, err := testclient.New(t).Do(req)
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

	require.NoError(t, writeGeneration(t.Context(), store, flt, fleet.First))

	flaky, steady := newFlakyEndpoint(t), newFlakyEndpoint(t)
	steadyDir, trackDir := t.TempDir(), t.TempDir()

	doc := fleet.Bootstrap(store.connection) +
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

	var tracked int

	want := newKeyLog(t)

	pass := 0
	sendPass := func() int {
		pass++

		got, tr, passErr := drv.pass(t.Context(), flt.Sets, outageContexts, pass)
		require.NoError(t, passErr, "requests of the pass failed")

		want.add(got...)

		tracked += tr

		return len(got)
	}

	// the traffic before the outage: everything is delivered as usual
	flaky.mode.Store(modeUp)

	offered := sendPass()
	t.Logf("%d feature events in a pass", offered)
	requireSettled(t, rel, offered, tracked, flakyExporter)

	// the first pass warmed what the relay keeps for the flag sets that it evaluated (the caches of the queries): the
	// growth that the outage causes is measured from here
	heapBefore := heapNow()

	snapshot := rel.Status().Events
	before := *statusOf(t, &snapshot, flakyExporter)

	assert.EqualValues(t, offered, before.Handed, "handed before the outage")
	assert.Zero(t, before.FlushFailures, "no failed flush before the outage")
	assert.Less(t, int64(before.Queued), int64(batchSize), "the flaky exporter flushed every full batch")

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
	wantKept := int64(before.Queued) + int64(outage)
	wantDropped := uint64(0)

	if tt.queueLimit > 0 {
		wantKept = tt.queueLimit
		wantDropped = uint64(max(int64(before.Queued)+int64(outage)-tt.queueLimit, 0))
	}

	assert.EqualValues(t, offered, flakyStatus.Handed, "handed to the flaky exporter")
	assert.Equal(t, before.Exported, flakyStatus.Exported, "nothing is exported during the outage")
	assert.EqualValues(t, wantKept, flakyStatus.Queued, "events kept by the flaky exporter")
	assert.Equal(t, wantDropped, flakyStatus.Dropped.Overflow, "events dropped by overflow during the outage")
	assert.Equal(t, wantDropped, flakyStatus.Dropped.Total(), "no other drop")
	assert.EqualValues(t, 1, flakyStatus.FlushFailures, "one failed flush: the pause has not ended")
	assert.EqualValues(t, 1, flaky.failed.Load(), "one request reached the endpoint")
	assert.Equal(t, events.StateRunning, flakyStatus.State)

	assert.Equal(t, wantDropped, exporterMetric(t, rel.OpsURL, "semaphore_exporter_dropped_events_total",
		flakyExporter, "overflow"), "the drops that /metrics shows")

	// the other exporters are whole: every event handed, nothing dropped, every full batch flushed
	for _, name := range []string{steadyHook, steadyFile} {
		exp := statusOf(t, &status, name)
		assert.EqualValues(t, exp.Handed, offered, name+" handed")
		assert.Zero(t, exp.Dropped.Total(), name+" dropped")
		assert.Zero(t, exp.FlushFailures, name+" failed flushes")
		assert.Less(
			t, int64(exp.Queued), int64(batchSize), name+" holds less than a batch: every full batch was flushed",
		)
		assert.EqualValues(t, exp.Exported, int64(offered)-int64(exp.Queued), name+" exported")
	}

	// the peak: during the outage the heap holds the events that the exporter kept, up to its limit, and a fixed
	// room. The lists of the keys are in files, so the test adds nothing that grows with the outage. This bound proves
	// that the exporter does not keep the events that it dropped (a kilobyte each would exceed it at the full size).
	peak := int64(min(heapNow(), math.MaxInt64)) - int64(min(heapBefore, math.MaxInt64))
	t.Logf("growth of the live heap during the outage: %d bytes", peak)
	assert.Less(t, peak, int64(heapRoom)+wantKept*heapPerEvent, "growth of the live heap during the outage")

	// recovery: the endpoint answers again, the pause ends, and the next events flush everything that was kept
	flaky.mode.Store(modeUp)
	clk.advance(pauseStep)

	offered += sendPass()

	require.Eventually(t, func() bool {
		current := rel.Status().Events
		exp, ok := findStatus(&current, flakyExporter)

		return ok && exp.Handed == uint64(max(offered, 0)) && exp.Queued < batchSize
	}, settleBound, settleTick, "the flaky exporter delivers what it kept")

	// the end of the outage: what the exporter kept is delivered and freed. The heap is back to where it was before the
	// outage within the fixed room, whatever the number of events of the outage: a leak of any size per event would
	// show here.
	remaining := int64(min(heapNow(), math.MaxInt64)) - int64(min(heapBefore, math.MaxInt64))
	t.Logf("growth of the live heap after the recovery: %d bytes", remaining)
	assert.Less(t, remaining, int64(heapRoom), "growth of the live heap after the recovery")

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

	assert.EqualValues(
		t,
		int64(offered)-int64(min(flakyStatus.Dropped.Total(), math.MaxInt64))-int64(flakyStatus.Queued),
		flakyStatus.Exported,
		"handed = exported + dropped + queued",
	)
	assert.Equal(
		t,
		flakyStatus.Dropped.Total(),
		exporterMetric(t, rel.OpsURL, "semaphore_exporter_dropped_events_total",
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
	assert.Equal(t, uint64(max(offered, 0))-dropped, flakyStatus.Exported, "exported at the end")

	wantKeys := want.keys(t)

	steadyGot := steady.got.keys(t)
	assert.Equal(t, wantKeys, steadyGot, "the steady webhook got every event once")

	fileGot := jsonLines(t, steadyDir)
	slices.Sort(fileGot)
	assert.Equal(t, wantKeys, fileGot, "the steady file got every event once")

	flakyGot := flaky.got.keys(t)
	assert.Len(
		t,
		flakyGot,
		offered-int(min(dropped, math.MaxInt64)),
		"the events missing at the flaky endpoint are the drops",
	)
	assert.Len(t, slices.Compact(slices.Clone(flakyGot)), len(flakyGot), "no event twice at the flaky endpoint")
	assert.Empty(t, unknownIn(wantKeys, flakyGot), "the flaky endpoint got only events that were sent")
	assert.Len(t, jsonLines(t, trackDir), tracked, "tracking events")

	flaky.srv.Close()
	steady.srv.Close()

	settle(t, baseline, transport)
}

// requireSettled waits until the exporters were handed all the events that the passes sent and their queues took them
// (the status says none is waiting), and the exporters that are healthy flushed every full batch: the dispatcher
// hands events over in the background. The exporters named in alsoFlushed (the flaky one, while its endpoint is up)
// must have flushed every full batch too.
func requireSettled(t *testing.T, rel *relay.Relay, offered, tracked int, alsoFlushed ...string) {
	t.Helper()

	require.Eventually(t, func() bool {
		snapshot := rel.Status().Events

		for _, name := range []string{flakyExporter, steadyHook, steadyFile} {
			exp, ok := findStatus(&snapshot, name)
			if !ok || exp.Handed != uint64(max(offered, 0)) || exp.Waiting != 0 {
				return false
			}
		}

		exp, ok := findStatus(&snapshot, trackingExporter)

		return ok && exp.Handed == uint64(max(tracked, 0)) && exp.Waiting == 0
	}, settleBound, settleTick, "the events of the passes are handed to every exporter and taken by its queue")

	require.Eventually(t, func() bool {
		snapshot := rel.Status().Events

		for _, name := range append([]string{steadyHook, steadyFile}, alsoFlushed...) {
			if exp, ok := findStatus(&snapshot, name); !ok || exp.Queued >= batchSize {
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
