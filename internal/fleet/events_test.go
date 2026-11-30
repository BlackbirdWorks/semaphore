package fleet_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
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

	return l.buf.Write(p)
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

		require.NoError(t, json.Unmarshal(scanner.Bytes(), &line))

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

		require.NoError(t, json.Unmarshal(scanner.Bytes(), &event))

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

		if json.NewDecoder(r.Body).Decode(&body) != nil {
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

// publicObjects is the flag set without API keys: the caller without a key is served by it.
func publicObjects(t *testing.T) []fleet.Object {
	t.Helper()

	sets, err := controlplane.MarshalFlagSet(&controlplane.FlagSetDocument{
		FlagSets: []controlplane.FlagSet{{Name: publicSet, Sources: []string{publicSet + "-flags"}}},
	})
	require.NoError(t, err)

	flags := "" + publicFlag + ": {variations: {on: true, off: false}, defaultRule: {variation: \"on\"}}\n"

	return []fleet.Object{
		{Name: publicSet + "-sets", Kind: controlplane.KindFlagSets, Body: sets},
		{Name: publicSet + "-flags", Kind: controlplane.KindFlags, Body: []byte(flags)},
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
	data, err := json.Marshal(body)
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

	err = json.Unmarshal(raw, &out)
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
				if pass == evalPasses && i == lastContext && flag == set.Flags[len(set.Flags)-1] {
					select {
					case <-d.gate:
					case <-ctx.Done():
					}
				}

				if ctx.Err() != nil {
					return want, tracked, fmt.Errorf("cancelled: %w", ctx.Err())
				}

				d.pace(ctx)

				_, err := d.post(ctx, "/v1/feature/"+flag.Key+"/eval", set.APIKey, v1Body(v1Context(user, evc)))
				if err != nil {
					return want, tracked, fmt.Errorf("eval %s: %w", flag.Key, err)
				}

				want = append(want, flag.Key+"|"+user)

				d.tick()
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
			return st.Exporters[i].Queued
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
	pub, err := s3publish.New(
		store.api,
		&s3publish.Config{Bucket: store.bucket, Channel: channel, Connection: connection},
	)
	require.NoError(t, err)

	extra := publicObjects(t)
	_, err = publish(t.Context(), pub, flt, fleet.First, extra...)
	require.NoError(t, err)

	trackDir := t.TempDir()
	doc := fleet.Bootstrap(store.connection, pub.ManifestKey(), channel)
	doc = strings.Replace(doc, "controlPlane:", sink.connections+"controlPlane:", 1) +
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

	_, err = publish(t.Context(), pub, flt, fleet.Reload, extra...)
	require.NoError(t, err)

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

	settle(t, baseline)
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
