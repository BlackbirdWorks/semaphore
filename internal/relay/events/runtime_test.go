package events_test

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/notifier"
)

const (
	canaryURL    = "CANARY-URL-9f3a"
	canaryHeader = "CANARY-HEADER-5b2e"
	canaryAzure  = "CANARY-AZURE-1d8d"
)

// stopGateManager is a manager whose Stop signals that it was called and then waits for a gate.
type stopGateManager struct {
	exporter.NoDrops

	gate    chan struct{}
	entered chan struct{}
}

// managerSequence builds a manager per exporter instance: the first one has a Stop that waits for the gate, the others
// are fake managers kept in the order they were built.
type managerSequence struct {
	gate    chan struct{}
	entered chan struct{}
	fakes   []*fakeManager
	built   int
	mu      sync.Mutex
}

// TestRuntime_ReloadFromBootstrapDocument builds a runtime from a bootstrap document and reloads it: the kept
// exporter stays, the changed one is rebuilt, a document with a broken entry changes nothing.
func TestRuntime_ReloadFromBootstrapDocument(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	doc := func(extra string) string {
		return fmt.Sprintf(
			"exporters:\n  files: {kind: file, outputDir: %s, flushInterval: 1h}\n  logs: {kind: log%s}\n",
			dir,
			extra,
		)
	}

	rec, _ := newLogRecorder()
	runtime := newRuntime(
		t,
		&events.RuntimeConfig{
			Logger: slog.New(rec),
			Builder: events.Builder{
				Secrets: bootstrap.LoadOptions{
					LookupEnv:          nil,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				},
			},
		},
	)

	changes := make(chan flagruntime.Change)
	require.NoError(t, runtime.Start(context.Background(), changes))
	require.ErrorIs(t, runtime.Start(context.Background(), changes), events.ErrAlreadyStarted)

	cfg, _ := parse(t, doc(""))

	report, err := runtime.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	assert.Equal(t, events.ReloadSet{Added: []string{nameFiles, "logs"}}, report.Exporters)

	cfg, _ = parse(t, doc(", logFormat: '{{.Key}}'"))

	report, err = runtime.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	assert.Equal(t, events.ReloadSet{Kept: []string{nameFiles}, Replaced: []string{"logs"}}, report.Exporters)

	// a broken document changes nothing
	broken := events.SpecsFrom(cfg)
	broken.Exporters = map[string]bootstrap.Exporter{nameFiles: {Kind: bootstrap.ExporterFile}}

	_, err = runtime.Reload(context.Background(), broken)
	require.ErrorIs(t, err, events.ErrInvalidSettings)
	assert.Len(t, runtime.Status().Exporters, 2, "one entry per name: files and logs")

	assert.True(t, runtime.Collect(ev(1)))

	shutdown, err := runtime.Shutdown(bounded(t))
	require.NoError(t, err)
	assert.Len(t, shutdown.Drained, 2)
	assert.False(t, runtime.Collect(ev(2)))
}

func TestRuntime_ReloadErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare func(t *testing.T, runtime *events.Runtime)
		specs   events.Specs
		wantErr error
		name    string
	}{
		{
			name:    "an exporter of an unknown kind",
			specs:   events.Specs{Exporters: map[string]bootstrap.Exporter{"e": {Kind: kindNope}}},
			wantErr: events.ErrUnknownKind,
		},
		{
			name:    "a notifier of an unknown kind",
			specs:   events.Specs{Notifiers: map[string]bootstrap.Notifier{"n": {Kind: kindNope}}},
			wantErr: events.ErrUnknownKind,
		},
		{
			name: "after the shutdown", specs: events.Specs{}, wantErr: events.ErrClosed,
			prepare: func(t *testing.T, runtime *events.Runtime) {
				t.Helper()

				_, err := runtime.Shutdown(bounded(t))
				require.NoError(t, err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runtime := newRuntime(t, &events.RuntimeConfig{})
			require.NoError(t, runtime.Start(context.Background(), nil))

			t.Cleanup(func() {
				_, err := runtime.Shutdown(canceled())
				require.NoError(t, err)
			})

			if tt.prepare != nil {
				tt.prepare(t, runtime)
			}

			_, err := runtime.Reload(context.Background(), tt.specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestRuntime_ErrorsNeverCarrySecrets(t *testing.T) {
	t.Parallel()

	env := map[string]string{envURL: "https://hook.example/" + canaryURL, envSecret(): canarySecret()}
	cfg, opts := parseDoc(
		t,
		connections+"exporters:\n  bad: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET},"+
			" headers: {X: {fromEnv: UNSET}}}\n",
		env,
	)

	_, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.ErrorIs(t, err, events.ErrUnresolvedSecret)
	assert.NotContains(t, err.Error(), canaryURL)
	assert.NotContains(t, err.Error(), canarySecret())
	assert.Contains(t, err.Error(), fmt.Sprintf("exporters[0] %q", nameBad))
}

// TestExporterStatus checks the counters of the status against an exporter that succeeds and one that fails.
func TestExporterStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err         error
		name        string
		wantClass   events.ErrorClass
		wantState   string
		wantFail    uint64
		wantExport  uint64
		wantDropped uint64
	}{
		{name: "healthy", wantClass: events.ErrorNone, wantState: events.StateStopped, wantExport: 3},
		{
			name:        "failing",
			err:         context.DeadlineExceeded,
			wantClass:   events.ErrorTimeout,
			wantState:   events.StateStopped,
			wantFail:    1,
			wantDropped: 3,
		},
		{
			name:        "canceled",
			err:         context.Canceled,
			wantClass:   events.ErrorCanceled,
			wantState:   events.StateStopped,
			wantFail:    1,
			wantDropped: 3,
		},
		{
			name:        "other",
			err:         assert.AnError,
			wantClass:   events.ErrorOther,
			wantState:   events.StateStopped,
			wantFail:    1,
			wantDropped: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &nopExporter{err: tt.err}
			cfg := exporter.Config{
				FlushInterval:    0,
				MaxEventInMemory: 1000,
				Exporter:         nil,
				Now:              nil,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			}

			disp := newDispatcher(t, &events.DispatcherConfig{})
			require.NoError(t, disp.Start(context.Background()))

			_, err := disp.Apply(
				context.Background(),
				[]events.ExporterDef{events.NewExporterDef(&events.ExporterDefParams{
					Name:     "a",
					Kind:     kindFile,
					Identity: "v1",
					Exporter: sink,
					Closer:   nil,
					Config:   cfg,
				})},
			)
			require.NoError(t, err)

			for i := range 3 {
				require.True(t, disp.Collect(ev(i)))
			}

			report, err := disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantClass, got.LastError)
			assert.Equal(t, tt.wantState, got.State)
			assert.Equal(t, tt.wantExport, got.Exported)
			assert.Equal(t, tt.wantFail, got.FlushFailures)
			assert.Equal(t, tt.wantDropped, got.Dropped.Drain, "events a failed flush could not deliver")
			assert.Equal(t, int64(min(tt.wantDropped, math.MaxInt64)), report.Undelivered)
			assert.Equal(t, uint64(3), got.Handed)
			assert.Equal(t, uint64(1), got.Flushes)
		})
	}
}

func (*stopGateManager) AddEvent(events.Event) {}

func (*stopGateManager) QueueEvents([]events.Event) {}

func (*stopGateManager) Start() {}

func (s *stopGateManager) Stop(context.Context) error {
	if s.entered != nil {
		s.entered <- struct{}{}
	}

	if s.gate != nil {
		<-s.gate
	}

	return nil
}

func (m *managerSequence) factory() events.NewManagerFunc {
	return func(string, exporter.Config, *slog.Logger) events.EventManager {
		m.mu.Lock()
		defer m.mu.Unlock()

		m.built++

		if m.built == 1 && m.gate != nil {
			return &stopGateManager{gate: m.gate, entered: m.entered}
		}

		fake := &fakeManager{signal: make(chan struct{}, 8)}
		m.fakes = append(m.fakes, fake)

		return fake
	}
}

// last returns the manager built last.
func (m *managerSequence) last() *fakeManager {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.fakes[len(m.fakes)-1]
}

func (m *managerSequence) fake(idx int) *fakeManager {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.fakes[idx]
}

func exporterDefs(identity string) []events.ExporterDef {
	return []events.ExporterDef{events.NewExporterDef(&events.ExporterDefParams{
		Name:     "e",
		Kind:     kindFile,
		Identity: identity,
		Exporter: echoExporter{},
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
	})}
}

func notifierDefs(identity string, notify notifier.Notifier) []events.NotifierDef {
	return []events.NotifierDef{events.NewNotifierDef("n", "webhook", identity, notify)}
}

// Overlapping reloads leave one configuration. Reload A waits for the drain of the old exporter (its Stop is gated)
// while reload B runs to the end. When A resumes, the exporters and the notifiers are those of B, not a mix: both sets
// of a reload are published in one operation.
func TestRuntime_Apply_OverlappingReloadsLeaveOneConfiguration(t *testing.T) {
	t.Parallel()

	gate := newGate(t)
	managers := &managerSequence{gate: gate, entered: make(chan struct{}, 4)}
	log := &orderLog{}
	notifiers := map[string]*gatedNotifier{}

	for _, label := range []string{"0", "1", "2"} {
		notifiers[label] = &gatedNotifier{got: make(chan struct{}, 4), label: "n" + label + "-", log: log}
	}

	runtime := events.NewRuntime(&events.RuntimeConfig{NewManager: managers.factory()})
	changes := make(chan flagruntime.Change)

	require.NoError(t, runtime.Start(context.Background(), changes))
	shutdownOnCleanup(t, runtime)

	apply := func(generation string) (events.ReloadReport, error) {
		return runtime.Apply(
			context.Background(),
			exporterDefs("v"+generation),
			notifierDefs("v"+generation, notifiers[generation]),
		)
	}

	_, err := apply("0")
	require.NoError(t, err)

	reloadedA := make(chan struct{})

	go func() {
		defer close(reloadedA)

		_, reloadErr := apply("1")
		assert.NoError(t, reloadErr)
	}()

	// A published its sets and waits for the old exporter, whose Stop is gated
	await(t, managers.entered, "the old exporter to be stopped")

	_, err = apply("2")
	require.NoError(t, err)

	close(gate)
	await(t, reloadedA, "reload A to return")

	// what is collected and what is changed from now on goes to the sets of reload B
	require.True(t, runtime.Collect(ev(1)))
	managers.last().waitFor(t, 1)

	changes <- addedChange("k")

	await(t, notifiers["2"].got, "the notifier of reload B to get the change")

	assert.Equal(t, []string{"flag-1"}, keys(managers.last().got()), "the exporter of reload B gets the event")
	assert.Empty(t, managers.fake(0).got(), "the exporter of reload A gets nothing")
	assert.Equal(t, []string{"n2-k"}, log.get(), "only the notifier of reload B is called")
}

// A reload that replaces an exporter and a notifier together runs the two drains at the same time. Each side has a
// deadline of its own context, created when the sets are published: the deadline of the notifier cuts the old notifier
// and frees its replacement while the exporter, whose own deadline has not passed, is still being waited for. A reload
// that waited for the exporter first could not do this.
func TestRuntime_Apply_ReloadDrainsRunAtTheSameTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		exporterGate     chan struct{}
		notifierGate     chan struct{}
		name             string
		wantCutExporters []string
		wantCutNotifiers []string
	}{
		{
			name: "the old exporter and the old notifier are stuck", exporterGate: make(chan struct{}),
			notifierGate: make(chan struct{}), wantCutExporters: []string{"e"}, wantCutNotifiers: []string{"n"},
		},
		{
			name: "only the old exporter is stuck", exporterGate: make(chan struct{}), notifierGate: nil,
			wantCutExporters: []string{"e"}, wantCutNotifiers: nil,
		},
		{
			name: "only the old notifier is stuck", exporterGate: nil, notifierGate: make(chan struct{}),
			wantCutExporters: nil, wantCutNotifiers: []string{"n"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			managers := &managerSequence{gate: tt.exporterGate, entered: make(chan struct{}, 1)}
			expCancel, notCancel := make(chan context.CancelFunc, 4), make(chan context.CancelFunc, 4)
			hook := func(out chan context.CancelFunc) events.DrainContextFunc {
				return func(parent context.Context) (context.Context, context.CancelFunc) {
					ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
					out <- cancel

					return ctx, cancel
				}
			}

			runtime := events.NewRuntime(&events.RuntimeConfig{
				NewManager:           managers.factory(),
				ExporterDrainContext: hook(expCancel),
				NotifierDrainContext: hook(notCancel),
			})
			changes := make(chan flagruntime.Change)

			require.NoError(t, runtime.Start(context.Background(), changes))
			shutdownOnCleanup(t, runtime)

			// the gates are opened when the test ends, whatever its outcome. The cleanups run in the reverse order,
			// so they are opened before the runtime is shut down.
			openOnCleanup(t, tt.exporterGate, tt.notifierGate)

			log := &orderLog{}
			oldN := &gatedNotifier{gate: tt.notifierGate, entered: make(chan struct{}, 1), label: "old-", log: log}
			newN := &gatedNotifier{got: make(chan struct{}, 4), label: "new-", log: log}

			_, err := runtime.Apply(context.Background(), exporterDefs("v1"), notifierDefs("v1", oldN))
			require.NoError(t, err)

			// the drains of the first publication are of nothing: their deadlines are not the ones under test
			awaitCancel(t, expCancel)
			awaitCancel(t, notCancel)

			if tt.notifierGate != nil {
				changes <- addedChange("0")

				await(t, oldN.entered, "the old notifier to take its change")
			}

			type result struct {
				err    error
				report events.ReloadReport
			}

			applied := make(chan result, 1)

			go func() {
				report, applyErr := runtime.Apply(context.Background(), exporterDefs("v2"), notifierDefs("v2", newN))
				applied <- result{report: report, err: applyErr}
			}()

			// both deadlines exist before any wait ends: the waits started together
			cancelExporter := awaitCancel(t, expCancel)
			cancelNotifier := awaitCancel(t, notCancel)

			// the deadline of the notifier passes (a notifier that is not stuck ends by itself): the old notifier is
			// cut, its replacement receives a change
			if tt.notifierGate != nil {
				cancelNotifier()
			}

			changes <- addedChange("1")

			await(t, newN.got, "the replacement notifier to receive a change")

			if tt.exporterGate != nil {
				await(t, managers.entered, "the old exporter to be stopped")

				select {
				case <-applied:
					require.FailNow(t, "the reload returned while the deadline of the exporter had not passed")
				default:
				}

				cancelExporter()
			}

			got := await(t, applied, "the reload")

			require.NoError(t, got.err)
			assert.Equal(t, tt.wantCutExporters, got.report.Exporters.Cut)
			assert.Equal(t, tt.wantCutNotifiers, got.report.Notifiers.Cut)
		})
	}
}

func awaitCancel(t *testing.T, ch <-chan context.CancelFunc) context.CancelFunc {
	t.Helper()

	return await(t, ch, "the deadline of a drain to be created")
}

func canarySecret() string {
	return testsecret.Decode("Q0FOQVJZLVNFQ1JFVC03N2Mx")
}
