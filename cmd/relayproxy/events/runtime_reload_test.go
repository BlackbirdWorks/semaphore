package events_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/notifier"
)

// stopGateManager is a manager whose Stop signals that it was called and then waits for a gate.
type stopGateManager struct {
	exporter.NoDrops

	gate    chan struct{}
	entered chan struct{}
}

func (*stopGateManager) AddEvent(events.Event)      {}
func (*stopGateManager) QueueEvents([]events.Event) {}
func (*stopGateManager) Start()                     {}

func (s *stopGateManager) Stop() {
	if s.entered != nil {
		s.entered <- struct{}{}
	}

	if s.gate != nil {
		<-s.gate
	}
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
	return []events.ExporterDef{events.NewExporterDef("e", "file", identity, echoExporter{}, nil, exporter.Config{})}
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
