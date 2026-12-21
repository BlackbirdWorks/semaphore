package events_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

var (
	errDNS         = errors.New("lookup store.example: no such host")
	errAuth        = errors.New("WRONGPASS invalid username-password pair")
	errDialRefused = errors.New("connection refused")
)

var errReadOnlyStore = fmt.Errorf("fake: write failed: %w", exporter.ErrReadOnly)

// answering is an engine exporter that answers its calls with the errors of its script, in turn (nil is a success).
type answering struct {
	script []error
	calls  atomic.Int64
}

// failStep is one flush of a script: the time that passes before it and its answer (nil is a success).
type failStep struct {
	err     error
	elapsed time.Duration
}

func (*answering) IsBulk() bool { return true }

func (s *answering) Export(context.Context, []exporter.ExportableEvent) error {
	return s.script[s.calls.Add(1)-1]
}

// TestExporter_FailureLog: a failure that goes on logs one line for its failure class, not one line for each flush;
// a new class and the end of the failure log one line each. The counters (flush failures, drops) carry the rest.
func TestExporter_FailureLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantClass     events.ErrorClass
		script        []error
		retry         events.RetryPolicy
		wantKept      int
		wantDropped   int
		wantRecovered int
	}{
		{
			name: "the same failure on every flush", script: []error{assert.AnError, assert.AnError, assert.AnError},
			retry: events.RetryPolicy{MaxAttempts: 1}, wantKept: 1, wantClass: events.ErrorOther,
		},
		{
			name: "a failure that ends", script: []error{assert.AnError, assert.AnError, nil},
			retry: events.RetryPolicy{MaxAttempts: 1}, wantKept: 1, wantRecovered: 1, wantClass: events.ErrorNone,
		},
		{
			name:   "a failure, its end, and the same failure again",
			script: []error{assert.AnError, nil, assert.AnError},
			retry:  events.RetryPolicy{MaxAttempts: 1}, wantKept: 2, wantRecovered: 1, wantClass: events.ErrorOther,
		},
		{
			name:      "a read-only store after another failure",
			script:    []error{assert.AnError, errReadOnlyStore, errReadOnlyStore},
			retry:     events.RetryPolicy{MaxAttempts: 1},
			wantKept:  2,
			wantClass: events.ErrorReadOnly,
		},
		{
			name: "a success alone logs nothing", script: []error{nil, nil},
			retry: events.RetryPolicy{MaxAttempts: 1}, wantClass: events.ErrorNone,
		},
		{
			name: "dropped batches: one line, every drop counted", script: []error{errReadOnlyStore, errReadOnlyStore},
			retry: events.RetryPolicy{MaxAttempts: 1, Drop: true}, wantDropped: 1, wantClass: events.ErrorReadOnly,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &answering{script: tt.script}
			disp := newDispatcher(t, &events.DispatcherConfig{NewManager: storeManagers()})
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					Exporter: nil, Now: nil, FlushInterval: 0, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
					MaxFlushBackoff: 0, RetryMaxElapsed: 0,
				},
			})
			expDef.Pipeline = events.Pipeline{Retry: tt.retry}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(context.Background(), logger)
			batch := []exporter.ExportableEvent{ev(0)}

			for range tt.script {
				//nolint:errcheck // error ignored; test checks state, report, or logs
				_ = expDef.Config.Exporter.Export(ctx, batch)
			}

			assert.Equal(t, tt.wantKept, logs.FilterMessageSnippet("is kept for the next flush").Len())
			assert.Equal(t, tt.wantDropped, logs.FilterMessageSnippet("a batch is dropped").Len())
			assert.Equal(t, tt.wantRecovered, logs.FilterMessageSnippet("exports again").Len())

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantClass, got.LastError)
		})
	}
}

// TestDispatcher_ReadOnlyStatus: the status of an exporter that can tell shows its read-only state when it is asked,
// and the collector shows the same as a gauge with the labels of the other exporter metrics.
func TestDispatcher_ReadOnlyStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		readOnly  events.ReadOnlyFunc
		name      string
		wantGauge float64
		wantState bool
	}{
		{name: "an exporter that cannot tell"},
		{name: "read-only", readOnly: func() bool { return true }, wantState: true, wantGauge: 1},
		{name: "writable", readOnly: func() bool { return false }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disp := newDispatcher(t, &events.DispatcherConfig{NewManager: storeManagers()})
			require.NoError(t, disp.Start(context.Background()))

			expDef := def("a", "v1")
			expDef.ReadOnly = tt.readOnly

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			assert.Equal(t, tt.wantState, statusOf(t, new(disp.Status()), "a").ReadOnly)

			metrics := gather(t, disp)
			want := map[string]string{labelExporter: "a", labelKind: kindFile}
			assert.InDelta(t, tt.wantGauge, find(t, metrics["semaphore_exporter_read_only"], want).value, 0)
		})
	}
}

// TestDispatcher_UsageLostStatus: an exporter that can tell what usage it lost for good shows it in its status and as
// a counter, read when asked; an exporter that cannot tell shows 0.
func TestDispatcher_UsageLostStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		lost     events.LostFunc
		name     string
		wantLost int64
	}{
		{name: "an exporter that cannot tell"},
		{name: "nothing lost", lost: func() int64 { return 0 }},
		{name: "lost counts", lost: func() int64 { return 42 }, wantLost: 42},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disp := newDispatcher(t, &events.DispatcherConfig{NewManager: storeManagers()})
			require.NoError(t, disp.Start(context.Background()))

			expDef := def("a", "v1")
			expDef.UsageLost = tt.lost

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			assert.Equal(t, tt.wantLost, statusOf(t, new(disp.Status()), "a").UsageLost)

			metrics := gather(t, disp)
			want := map[string]string{labelExporter: "a", labelKind: kindFile}
			lost := find(t, metrics["semaphore_exporter_usage_lost_total"], want)
			assert.InDelta(t, float64(tt.wantLost), lost.value, 0)
		})
	}
}

// TestExporter_FailureLogText: the log of a failure that goes on follows the message, not only the class: a new
// message of the same class logs again, a message that changes with every flush logs one line a minute at most, and
// a failure that goes on is reminded every fifteen minutes with the count of the flushes that failed since.
func TestExporter_FailureLogText(t *testing.T) {
	t.Parallel()

	changing := make([]failStep, 0, 30)

	for i := range 30 {
		err := fmt.Errorf("dial 10.0.0.1:%d: %w", 40000+i, errDialRefused)
		changing = append(changing, failStep{err: err, elapsed: 20 * time.Second})
	}

	tests := []struct {
		name         string
		script       []failStep
		wantFailed   int64
		wantFirst    int
		wantReminded int
		wantRecover  int
		drop         bool
	}{
		{
			name:      "same class, new text",
			script:    []failStep{{err: errDNS}, {err: errAuth, elapsed: 2 * time.Minute}},
			wantFirst: 2,
		},
		{
			name: "same text is not logged again",
			script: []failStep{
				{err: errDNS}, {err: errDNS, elapsed: 2 * time.Minute}, {err: errDNS, elapsed: 2 * time.Minute},
			},
			wantFirst: 1,
		},
		{
			name:      "a new text within a minute waits for the minute",
			script:    []failStep{{err: errDNS}, {err: errAuth, elapsed: time.Second}},
			wantFirst: 1,
		},
		{
			name:      "a text that changes every 20 s flush logs one line a minute at most (10 minutes, 10 lines)",
			script:    changing,
			wantFirst: 10,
		},
		{
			name: "reminder after fifteen minutes with the count",
			script: []failStep{
				{err: errDNS},
				{err: errDNS, elapsed: 5 * time.Minute},
				{err: errDNS, elapsed: 5 * time.Minute},
				{err: errDNS, elapsed: 5 * time.Minute},
			},
			wantFirst: 1, wantReminded: 1, wantFailed: 3,
		},
		{
			name:      "the end of the failure is told once",
			script:    []failStep{{err: errDNS}, {err: nil}, {err: nil}},
			wantFirst: 1, wantRecover: 1,
		},
		{
			name:      "the drop path follows the same rule",
			script:    []failStep{{err: errDNS}, {err: errAuth, elapsed: 2 * time.Minute}},
			wantFirst: 2, drop: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var offset atomic.Int64

			base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			now := func() time.Time { return base.Add(time.Duration(offset.Load())) }

			errs := make([]error, len(tt.script))
			for i, step := range tt.script {
				errs[i] = step.err
			}

			sink := &answering{script: errs}
			disp := newDispatcher(t, &events.DispatcherConfig{NewManager: storeManagers(), Now: now})
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					Exporter: nil, Now: nil, FlushInterval: 0, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
					MaxFlushBackoff: 0, RetryMaxElapsed: 0,
				},
			})
			expDef.Pipeline = events.Pipeline{Retry: events.RetryPolicy{MaxAttempts: 1, Drop: tt.drop}}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(context.Background(), logger)
			batch := []exporter.ExportableEvent{ev(0)}

			for _, step := range tt.script {
				offset.Add(int64(step.elapsed))

				//nolint:errcheck // error ignored; test checks state, report, or logs
				_ = expDef.Config.Exporter.Export(ctx, batch)
			}

			first := logs.FilterMessageSnippet("the export failed through every attempt")
			reminded := logs.FilterMessageSnippet("the export still fails")

			assert.Equal(t, tt.wantFirst, first.Len())
			assert.Equal(t, tt.wantReminded, reminded.Len())
			assert.Equal(t, tt.wantRecover, logs.FilterMessageSnippet("exports again").Len())

			if tt.wantReminded == 1 {
				fields := reminded.All()[0].ContextMap()

				assert.Equal(t, tt.wantFailed, fields["failedFlushes"])
				assert.Equal(t, "other", fields["class"])
				assert.Contains(t, fmt.Sprint(fields["error"]), "no such host")
			}
		})
	}
}

// TestDispatcher_UsageLostSurvivesAReplacedInstance: the lost usage counts of an exporter that a later Apply replaces
// stay in the status of its name, once, and the new instance adds its own.
func TestDispatcher_UsageLostSurvivesAReplacedInstance(t *testing.T) {
	t.Parallel()

	disp := newDispatcher(t, &events.DispatcherConfig{NewManager: storeManagers()})
	require.NoError(t, disp.Start(context.Background()))

	var first, second atomic.Int64

	first.Store(5)

	one := def("a", "v1")
	one.UsageLost = first.Load

	_, err := disp.Apply(context.Background(), []events.ExporterDef{one})
	require.NoError(t, err)
	assert.EqualValues(t, 5, statusOf(t, new(disp.Status()), "a").UsageLost)

	first.Store(7) // lost during the final flush of the old instance

	two := def("a", "v2")
	two.UsageLost = second.Load

	_, err = disp.Apply(context.Background(), []events.ExporterDef{two})
	require.NoError(t, err)

	second.Store(2)

	assert.EqualValues(t, 9, statusOf(t, new(disp.Status()), "a").UsageLost, "7 of the old instance once, 2 of the new")
}
