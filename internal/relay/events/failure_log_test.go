package events_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// answering is an engine exporter that answers its calls with the errors of its script, in turn (nil is a success).
type answering struct {
	script []error
	calls  atomic.Int64
}

func (*answering) IsBulk() bool { return true }

func (s *answering) Export(context.Context, []exporter.ExportableEvent) error {
	return s.script[s.calls.Add(1)-1]
}

var errReadOnlyStore = fmt.Errorf("fake: write failed: %w", exporter.ErrReadOnly)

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

			expDef := events.NewExporterDef("a", kindFile, "v1", sink, nil, exporter.Config{
				Exporter: nil, Now: nil, FlushInterval: 0, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
				MaxFlushBackoff: 0, RetryMaxElapsed: 0,
			})
			expDef.Pipeline = events.Pipeline{Retry: tt.retry}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(context.Background(), logger)
			batch := []exporter.ExportableEvent{ev(0)}

			for range tt.script {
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
