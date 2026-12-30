package events_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"runtime"
	"runtime/pprof"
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
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
)

// wait is the longest a test waits for something that must happen: a missing event fails the test instead of
// hanging it. It is a bound, never a pause: every wait returns as soon as its condition holds.
const wait = 20 * time.Second

// pkgPrefix starts the name of a function of the package under test. The test package has another path
// (events_test), so its functions do not match.
const pkgPrefix = "github.com/blackbirdworks/semaphore/internal/relay/events."

// checkerFrame is the function that takes the goroutine dump: the goroutine that runs it is the checker.
const checkerFrame = "events_test.leakedGoroutines"

// Names of the steps of the tests of the drains.
const (
	gateReleased = "gate-released"
	waitReturned = "wait-returned"
)

// Names the tests share.
const (
	nameBad       = "bad"
	kindNope      = "nope"
	connSQS       = "sqsc"
	nameFiles     = "files"
	envURL        = "URL"
	eventOneKey   = "flag-1"
	eventTwoKey   = "flag-2"
	eventThreeKey = "flag-3"
	headerValue   = "header-value"
	hookURL       = "https://hook.example/x"
	kindWebhook   = "webhook"

	kindFile = "file"
	keyFlag0 = "flag-0"
	keyFlag4 = "flag-4"
	keyFlag5 = "flag-5"

	labelExporter = "exporter"
	labelKind     = "kind"
	labelNotifier = "notifier"
	labelState    = "state"
)

var labelSeq atomic.Int64 //nolint:gochecknoglobals // a counter of test labels

// fakeManager is a manager that records what it is given. A closed gate lets QueueEvents and Stop through.
type fakeManager struct {
	// signal gets one token per recorded event.
	signal chan struct{}
	// stopEntered gets a token when Stop is called.
	stopEntered chan struct{}
	gate        chan struct{}
	stopGate    chan struct{}
	entered     chan struct{}
	// exp is the exporter of the manager: Stop flushes the events to it, like the engine manager does.
	exp         exporter.Exporter
	name        string
	events      []*exporter.FeatureEvent
	mu          sync.Mutex
	stops       int
	starts      int
	dropped     atomic.Int64
	queuedBytes atomic.Int64
}

// factory builds fake managers and remembers them, by exporter name, in the order they were built.
type factory struct {
	stopEntered chan struct{}
	gate        chan struct{}
	stopGate    chan struct{}
	entered     chan struct{}
	managers    map[string][]*fakeManager
	mu          sync.Mutex
	built       int
}

// nopExporter is an engine exporter that records what it exports.
type nopExporter struct {
	err    error
	events [][]exporter.ExportableEvent
	mu     sync.Mutex
}

// recordingNotifier records the changes it gets. A closed gate lets Notify through.
type recordingNotifier struct {
	err     error
	gate    chan struct{}
	entered chan struct{}
	got     chan notifier.DiffCache
	panicOn string
	diffs   []notifier.DiffCache
	calls   atomic.Int64
	mu      sync.Mutex
}

// logRecorder is a slog handler that keeps the lines it is given.
type logRecorder struct {
	// onLine, when set, gets each line: it is a signal for a test that must act after a log line.
	onLine func(string)
	lines  *[]string
	mu     *sync.Mutex
	attrs  []slog.Attr
}

// gatedExporter is an engine exporter that waits for a gate before it exports.
type gatedExporter struct {
	gate chan struct{}
	// entered, when set, is closed by the first call of Export: the exporter is then held by the gate.
	entered   chan struct{}
	enterOnce sync.Once
	exported  atomic.Uint64
}

// tapManager wraps an engine manager and signals one token per event it is given, so that a test can wait for the
// events to reach the manager.
type tapManager struct {
	events.EventManager

	tap chan struct{}
}

// await fails the test when from does not receive within wait.
func await[T any]( //nolint:ireturn // the type parameter
	tb testing.TB, from <-chan T, what string) T {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), wait)
	defer cancel()

	select {
	case v := <-from:
		return v
	case <-ctx.Done():
		require.FailNow(tb, "timed out waiting for "+what)

		var zero T

		return zero
	}
}

// ev builds an event whose key identifies it.
func ev(id int) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind:         events.EventTypeFeature,
		Key:          "flag-" + strconv.Itoa(id),
		UserKey:      "u" + strconv.Itoa(id),
		ContextKind:  "",
		CreationDate: 0,
		Variation:    "",
		Value:        nil,
		Default:      false,
		Version:      "",
		Source:       "",
		Metadata:     nil,
	}
}

// keys returns the sorted keys of the events.
func keys(list []*exporter.FeatureEvent) []string {
	out := make([]string, 0, len(list))
	for _, e := range list {
		out = append(out, e.Key)
	}

	slices.Sort(out)

	return out
}

func (f *fakeManager) AddEvent(event events.Event) {
	f.QueueEvents([]events.Event{event})
}

func (f *fakeManager) QueueEvents(batch []events.Event) {
	if f.entered != nil {
		select {
		case f.entered <- struct{}{}:
		default:
		}
	}

	if f.gate != nil {
		<-f.gate
	}

	f.mu.Lock()
	for _, event := range batch {
		if feature, ok := event.(*exporter.FeatureEvent); ok {
			f.events = append(f.events, feature)
		}
	}
	f.mu.Unlock()

	for range batch {
		select {
		case f.signal <- struct{}{}:
		default:
		}
	}
}

func (f *fakeManager) Start() {
	f.mu.Lock()
	f.starts++
	f.mu.Unlock()
}

func (f *fakeManager) Stop(ctx context.Context) error {
	f.mu.Lock()
	f.stops++
	f.mu.Unlock()

	if f.stopEntered != nil {
		select {
		case f.stopEntered <- struct{}{}:
		default:
		}
	}

	if f.stopGate != nil {
		<-f.stopGate
	}

	f.mu.Lock()
	pending := make([]exporter.ExportableEvent, 0, len(f.events))

	for _, event := range f.events {
		pending = append(pending, event)
	}

	f.mu.Unlock()

	if f.exp != nil && len(pending) > 0 {
		//nolint:errcheck // error ignored; test checks state, report, or logs
		_ = f.exp.Export(ctx, pending)
	}

	return nil
}

func (f *fakeManager) DroppedEvents() int64 { return f.dropped.Load() }

func (f *fakeManager) QueuedBytes() int64 { return f.queuedBytes.Load() }

// FlushSoon does nothing: the manager flushes nothing on request.
func (*fakeManager) FlushSoon() {}

// waitFor waits until the manager recorded n more events than it had at the previous call.
func (f *fakeManager) waitFor(tb testing.TB, n int) {
	tb.Helper()

	for range n {
		await(tb, f.signal, "an event to reach the manager of "+f.name)
	}
}

func (f *fakeManager) got() []*exporter.FeatureEvent {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.events)
}

func (f *fakeManager) stopCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.stops
}

func newFactory() *factory { return &factory{managers: map[string][]*fakeManager{}} }

func (f *factory) build( //nolint:ireturn // implements events.NewManagerFunc
	name string, cfg exporter.Config, _ *slog.Logger,
) events.EventManager {
	f.mu.Lock()
	defer f.mu.Unlock()

	mgr := &fakeManager{
		exp:         cfg.Exporter,
		name:        name,
		gate:        f.gate,
		stopGate:    f.stopGate,
		entered:     f.entered,
		stopEntered: f.stopEntered,
		signal:      make(chan struct{}, 1<<16),
	}
	f.managers[name] = append(f.managers[name], mgr)
	f.built++

	return mgr
}

func (f *factory) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.built
}

func (f *factory) of(name string, generation int) *fakeManager {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.managers[name][generation]
}

func (f *factory) generations(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.managers[name])
}

func (*nopExporter) IsBulk() bool { return true }

func (n *nopExporter) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.events = append(n.events, slices.Clone(batch))

	return n.err
}

// def is the definition of an exporter with a fake engine exporter.
func def(name, identity string) events.ExporterDef {
	return events.NewExporterDef(&events.ExporterDefParams{
		Name:     name,
		Kind:     kindFile,
		Identity: identity,
		Exporter: &nopExporter{},
		Closer:   nil,
		Config: exporter.Config{
			Exporter:         nil,
			Now:              nil,
			FlushInterval:    0,
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
	})
}

// names returns def(name, "v1") for each name.
func defs(names ...string) []events.ExporterDef {
	out := make([]events.ExporterDef, 0, len(names))
	for _, n := range names {
		out = append(out, def(n, "v1"))
	}

	return out
}

// startDispatcher returns a started dispatcher with the fake manager factory.
func startDispatcher(tb testing.TB, fac *factory, cfg *events.DispatcherConfig) *events.Dispatcher {
	tb.Helper()

	cfg.NewManager = fac.build
	disp := events.NewDispatcher(cfg)

	require.NoError(tb, disp.Start(context.Background()))
	//nolint:errcheck // best-effort cleanup in test teardown
	cleanupBounded(tb, func() { _, _ = disp.Shutdown(canceled()) })

	return disp
}

// canceled returns a context that is already done: a drain under it is cut at once.
func canceled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	return ctx
}

// bounded returns a context that ends after wait, so that a drain that must succeed fails instead of hanging.
func bounded(tb testing.TB) context.Context {
	tb.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), wait)
	tb.Cleanup(cancel)

	return ctx
}

// waitDrains waits for the exporters that left the set to finish closing and returns what each of them did.
func waitDrains(tb testing.TB, disp *events.Dispatcher) []events.DrainResult {
	tb.Helper()

	results, err := disp.WaitDrains(bounded(tb))
	require.NoError(tb, err, "the exporters that left to finish closing")

	return results
}

// labelled counts the goroutines that carry the label value, with the goroutine profile. A goroutine inherits
// the labels of its creator, so the goroutines a component starts under [pprof.Do] are exactly those with the
// label: the count does not depend on the other tests that run in parallel.
func labelled(value string) int {
	var buf bytes.Buffer

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)

	header := regexp.MustCompile(`^(\d+) @`)
	label := `# labels: {"events-test":"` + value + `"}`
	total, current := 0, 0

	scanner := bufio.NewScanner(&buf)
	for scanner.Scan() {
		line := scanner.Text()
		if m := header.FindStringSubmatch(line); m != nil {
			//nolint:errcheck // test helper parses controlled fixture input
			current, _ = strconv.Atoi(m[1])

			continue
		}

		if strings.TrimSpace(line) == label {
			total += current
		}
	}

	return total
}

// assertNoLabelled asserts that no goroutine carries the label. A goroutine ends a moment after the signal that its
// owner waited for (a deferred close runs before the goroutine returns), so the count is waited for, bounded.
func assertNoLabelled(tb testing.TB, label, msg string) {
	tb.Helper()

	assert.Eventually(tb, func() bool { return labelled(label) == 0 }, 20*time.Second, time.Millisecond, msg)
}

// labeledRun runs fn under a unique label and returns the label value.
func labeledRun(tb testing.TB, fn func(ctx context.Context)) string {
	tb.Helper()

	value := fmt.Sprintf("%s-%d", tb.Name(), labelSeq.Add(1))

	pprof.Do(context.Background(), pprof.Labels("events-test", value), fn)

	return value
}

// change builds a change of a flag set; seq is the key of the flag it adds.
func change(flagSet string, seq int) flagruntime.Change {
	return flagruntime.Change{
		FlagSet: flagSet,
		Diff: notifier.DiffCache{
			Added: map[string]flagdef.Flag{strconv.Itoa(seq): nil},
		},
	}
}

func (r *recordingNotifier) Notify(_ context.Context, diff notifier.DiffCache) error {
	r.calls.Add(1)

	if r.entered != nil {
		select {
		case r.entered <- struct{}{}:
		default:
		}
	}

	if r.gate != nil {
		<-r.gate
	}

	if _, bad := diff.Added[r.panicOn]; r.panicOn != "" && bad {
		panic("boom")
	}

	r.mu.Lock()
	r.diffs = append(r.diffs, diff)
	r.mu.Unlock()

	if r.got != nil {
		r.got <- diff
	}

	return r.err
}

func (r *recordingNotifier) received() []notifier.DiffCache {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.diffs)
}

func newLogRecorder() (*logRecorder, func() []string) {
	rec := &logRecorder{lines: &[]string{}, mu: &sync.Mutex{}}

	return rec, func() []string {
		rec.mu.Lock()
		defer rec.mu.Unlock()

		return slices.Clone(*rec.lines)
	}
}

func (*logRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (l *logRecorder) Handle(_ context.Context, record slog.Record) error { //nolint:gocritic // slog.Handler signature
	var line strings.Builder

	_, _ = line.WriteString(record.Level.String() + " " + record.Message)

	write := func(a slog.Attr) bool {
		fmt.Fprintf(&line, " %s=%v", a.Key, a.Value.Resolve())

		return true
	}

	for _, a := range l.attrs {
		write(a)
	}

	record.Attrs(write)

	l.mu.Lock()
	*l.lines = append(*l.lines, line.String())
	l.mu.Unlock()

	if l.onLine != nil {
		l.onLine(line.String())
	}

	return nil
}

func (l *logRecorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &logRecorder{onLine: l.onLine, lines: l.lines, mu: l.mu, attrs: append(slices.Clone(l.attrs), attrs...)}
}

func (l *logRecorder) WithGroup(string) slog.Handler { return l }

// unknownKindExporter is an exporters section with one entry of a kind the builder does not know.
func unknownKindExporter() map[string]bootstrap.Exporter {
	return map[string]bootstrap.Exporter{nameBad: {Kind: kindNope}}
}

// parseDoc parses a bootstrap document with the secrets of env.
func parseDoc(tb testing.TB, doc string, env map[string]string) (*bootstrap.Config, bootstrap.LoadOptions) {
	tb.Helper()

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			v, ok := env[name]

			return v, ok
		},
		ReadFile: func(string) ([]byte, error) { return nil, os.ErrNotExist },
	}

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(tb, err)

	return cfg, opts
}

// connectionFactory returns a factory that knows the connections of cfg. It is what the relay will do when it
// switches to config v2: turn each connection of the bootstrap file into a spec.
func connectionFactory(
	tb testing.TB, cfg *bootstrap.Config, opts bootstrap.LoadOptions, options ...connection.Option,
) *connection.Factory {
	tb.Helper()

	fac := connection.New(options...)
	require.NoError(tb, fac.Replace(connectionFactorySpecs(tb, cfg, opts)))

	return fac
}

// connectionFactorySpecs turns the connections of cfg into specs.
func connectionFactorySpecs(
	tb testing.TB,
	cfg *bootstrap.Config,
	opts bootstrap.LoadOptions,
) map[string]connection.Spec {
	tb.Helper()

	specs := map[string]connection.Spec{}

	for name, conn := range cfg.Connections {
		var aws *bootstrap.AWS

		switch {
		case conn.S3 != nil:
			aws = &conn.S3.AWS
		case conn.Kinesis != nil:
			aws = &conn.Kinesis.AWS
		case conn.SQS != nil:
			aws = &conn.SQS.AWS
		case conn.Cloud.DynamoDB() != nil:
			aws = &conn.Cloud.DynamoDB().AWS
		case conn.Redshift != nil:
			aws = &conn.Redshift.AWS
		default:
			continue // not an AWS connection: the factory has nothing to build for it
		}

		common := connection.Common{Endpoint: aws.Endpoint, Region: aws.Region}

		if creds := aws.Credentials; creds != nil && creds.Type == bootstrap.CredentialsStatic {
			id, err := creds.AccessKeyID.Resolve(opts)
			require.NoError(tb, err)

			key, err := creds.SecretAccessKey.Resolve(opts)
			require.NoError(tb, err)

			common.Credentials = connection.Credentials{
				Type:            connection.CredentialsStatic,
				AccessKeyID:     id,
				SecretAccessKey: key,
			}
		}

		if creds := aws.Credentials; creds != nil && creds.Type == bootstrap.CredentialsWebIdentity {
			common.Credentials = connection.Credentials{
				Type: connection.CredentialsWebIdentity, RoleARN: creds.RoleARN, TokenFile: creds.TokenFile,
			}
		}

		if conn.S3 != nil {
			specs[name] = &connection.S3Spec{Common: common, Bucket: conn.S3.Bucket, PathStyle: conn.S3.PathStyle}

			continue
		}

		specs[name] = &connection.AWSSpec{Common: common, Type: conn.Type()}
	}

	return specs
}

// inner returns the engine exporter of a definition as the type T.
func inner[T exporter.Exporter]( //nolint:ireturn // the type parameter
	tb testing.TB, def *events.ExporterDef) T {
	tb.Helper()

	got, ok := def.Inner.Reveal().(T)
	require.True(tb, ok, "the exporter of kind %s is a %T", def.Kind, def.Inner.Reveal())

	return got
}

// assertExporterAccounting checks, for each exporter of the status, that every event handed to it is exported,
// dropped by one reason or still queued, and that nothing is counted twice: handed = exported + overflow + drain +
// queued, with no figure above what was handed.
func assertExporterAccounting(tb testing.TB, status *events.Status, when string) {
	tb.Helper()

	for i := range status.Exporters {
		exp := &status.Exporters[i]
		gone := exp.Exported + exp.Dropped.Overflow + exp.Dropped.Drain

		assert.LessOrEqual(
			tb,
			gone,
			exp.Handed,
			"%s: %s: exported and dropped events are more than what was handed",
			when,
			exp.Name,
		)
		assert.Equal(
			tb,
			exp.Handed,
			gone+exp.Queued,
			"%s: %s: handed = exported + overflow + drain + queued",
			when,
			exp.Name,
		)
	}
}

// assertGlobalAccounting checks the accounting of the shared channel for a set of exporters that did not change:
// every accepted event was handed to an exporter once (handed of any of them), counted as dropped, or is still in
// the channel.
func assertGlobalAccounting(tb testing.TB, status *events.Status, handed uint64, when string) {
	tb.Helper()

	dropped := status.Queue.Dropped

	assert.Equal(tb, status.Queue.Accepted, handed+dropped.NoExporter+dropped.Drain+uint64(max(status.Queue.Length, 0)),
		"%s: accepted = handed + no_exporter + drain + in the channel", when)
}

// statusOf returns the status of the exporter named name.
func statusOf(tb testing.TB, status *events.Status, name string) events.ExporterStatus {
	tb.Helper()

	for i := range status.Exporters {
		if status.Exporters[i].Name == name {
			return status.Exporters[i]
		}
	}

	require.FailNow(tb, "no exporter named "+name)

	return events.ExporterStatus{}
}

func (*gatedExporter) IsBulk() bool { return true }

func (g *gatedExporter) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	if g.entered != nil {
		g.enterOnce.Do(func() { close(g.entered) })
	}

	<-g.gate
	g.exported.Add(uint64(len(batch)))

	return nil
}

func (t *tapManager) QueueEvents(batch []events.Event) {
	t.EventManager.QueueEvents(batch)

	for range batch {
		select {
		case t.tap <- struct{}{}:
		default:
		}
	}
}

// tapped returns a manager constructor for the engine manager, and the channel of its tokens.
func tapped() (events.NewManagerFunc, chan struct{}) {
	tap := make(chan struct{}, 1<<16)

	return func(_ string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
		return &tapManager{
			EventManager: exporter.NewManager[events.Event]([]exporter.Config{cfg}, 0, logger),
			tap:          tap,
		}
	}, tap
}

// eventKeys returns the sorted keys of the events with the identifiers 0 to n-1.
func eventKeys(n int) []string {
	all := make([]*exporter.FeatureEvent, 0, n)
	for i := range n {
		all = append(all, ev(i))
	}

	return keys(all)
}

// addedKeys returns the sorted keys of the flags the diffs added.
func addedKeys(diffs []notifier.DiffCache) []string {
	var out []string

	for _, diff := range diffs {
		for key := range diff.Added {
			out = append(out, key)
		}
	}

	slices.Sort(out)

	return out
}

// newDispatcher returns a dispatcher that is shut down when the test ends.
func newDispatcher(tb testing.TB, cfg *events.DispatcherConfig) *events.Dispatcher {
	tb.Helper()

	disp := events.NewDispatcher(cfg)

	//nolint:errcheck // best-effort cleanup in test teardown
	cleanupBounded(tb, func() { _, _ = disp.Shutdown(canceled()) })

	return disp
}

// newNotifications returns a worker that is shut down when the test ends.
func newNotifications(tb testing.TB, cfg *events.NotificationsConfig) *events.Notifications {
	tb.Helper()

	notes := events.NewNotifications(cfg)

	//nolint:errcheck // best-effort cleanup in test teardown
	cleanupBounded(tb, func() { _ = notes.Shutdown(canceled()) })

	return notes
}

// newRuntime returns a runtime that is shut down when the test ends.
func newRuntime(tb testing.TB, cfg *events.RuntimeConfig) *events.Runtime {
	tb.Helper()

	rt := events.NewRuntime(cfg)

	//nolint:errcheck // best-effort cleanup in test teardown
	cleanupBounded(tb, func() { _, _ = rt.Shutdown(canceled()) })

	return rt
}

// leakedGoroutines returns the stacks of the goroutines of the package (the workers, the goroutines of the
// exporters and of the notifiers, the consumers) that are still running: see [leakedIn].
func leakedGoroutines() []string {
	buf := make([]byte, 1<<20)

	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]

			break
		}

		buf = make([]byte, 2*len(buf))
	}

	return leakedIn(string(buf))
}

// leakedIn returns the goroutines of a goroutine dump that belong to the package under test. A goroutine belongs
// to the package when any frame of its stack, or its "created by" frame, is a function of the package that is not
// a test function. So:
//   - a worker started by [sync.WaitGroup.Go] counts: its stack holds the closure of the package;
//   - a worker blocked inside a test double that package code called counts: the package frame is below it;
//   - a goroutine that a test started and that called into the package counts only while it is blocked inside the
//     package. Once the call returned no frame of the package is left, and it does not count;
//   - the runtime goroutines, the goroutines of the test framework and the goroutine of the checker do not count.
func leakedIn(dump string) []string {
	var leaked []string

	for stack := range strings.SplitSeq(dump, "\n\n") {
		if strings.Contains(stack, checkerFrame) {
			continue
		}

		for line := range strings.SplitSeq(stack, "\n") {
			name, found := strings.CutPrefix(strings.TrimPrefix(line, "created by "), pkgPrefix)
			if !found || strings.HasPrefix(name, "Test") || strings.HasPrefix(name, "Benchmark") {
				continue
			}

			leaked = append(leaked, stack)

			break
		}
	}

	return leaked
}

// exitAfterLeakCheck returns the exit code of the test binary: the code of the tests, or 1 when a goroutine of the
// package is still running once they ended (it waits for them, bounded, as they end by themselves).
func exitAfterLeakCheck(code int) int {
	if code != 0 {
		return code
	}

	deadline := time.After(30 * time.Second)

	for {
		leaked := leakedGoroutines()
		if len(leaked) == 0 {
			return 0
		}

		select {
		case <-deadline:
			_, _ = fmt.Fprintf(
				os.Stderr,
				"goroutines of the package still running after the tests:\n%s\n",
				strings.Join(leaked, "\n\n"),
			)

			return 1
		default:
			runtime.Gosched()
		}
	}
}

// plainFactory builds the connection factory of the connections of cfg.
func plainFactory(tb testing.TB, cfg *bootstrap.Config, opts bootstrap.LoadOptions) *connection.Factory {
	tb.Helper()

	return connectionFactory(tb, cfg, opts)
}

// noSecrets is a reader of secrets that reads none: every reference is unresolved.
func noSecrets(bootstrap.LoadOptions) bootstrap.LoadOptions { return bootstrap.LoadOptions{} }

// safeClose closes a gate that may be closed already.
func safeClose(gate chan struct{}) {
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = recover() }()

	close(gate)
}

// newGate returns a gate that blocks the workers of a test until the test opens it. It is opened when the test
// ends, whatever the outcome, so that a failure cannot leave a worker blocked: register it before anything that
// can fail. The test opens it with safeClose, or close if it opens it only once.
func newGate(tb testing.TB) chan struct{} {
	tb.Helper()

	gate := make(chan struct{})

	tb.Cleanup(func() { safeClose(gate) })

	return gate
}

// cleanupBounded runs a shutdown when the test ends and waits for it for a bounded time. A shutdown that waits
// for a worker held on a gate cannot hang the test: the gates are opened by their own cleanups, which run after
// this one, and the shutdown then ends by itself.
func cleanupBounded(tb testing.TB, shutdown func()) {
	tb.Helper()

	tb.Cleanup(func() {
		done := make(chan struct{})

		go func() {
			defer close(done)

			shutdown()
		}()

		select {
		case <-done:
		case <-time.After(10 * time.Second):
			tb.Log("the shutdown is held; it ends when the gates of the test are opened")
		}
	})
}

// openOnCleanup opens the gates of a table row when the test ends.
func openOnCleanup(tb testing.TB, gates ...chan struct{}) {
	tb.Helper()

	tb.Cleanup(func() {
		for _, gate := range gates {
			if gate != nil {
				safeClose(gate)
			}
		}
	})
}

// shutdownOnCleanup shuts a runtime down when the test ends and waits for it for a bounded time: a shutdown that
// waits for a worker held on a gate cannot hang the test, the gates are opened by their own cleanups, which run
// after this one.
func shutdownOnCleanup(tb testing.TB, rt *events.Runtime) {
	tb.Helper()

	//nolint:errcheck // best-effort cleanup in test teardown
	cleanupBounded(tb, func() { _, _ = rt.Shutdown(context.Background()) })
}

func envSecret() string {
	return testsecret.Decode("U0VDUkVU")
}

func secretValue() string {
	return "signing"
}
