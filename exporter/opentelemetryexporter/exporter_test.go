package opentelemetryexporter_test

import (
	"log/slog"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/opentelemetryexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	spanName   = "feature_flag.evaluate"
	flagKey    = "my-flag"
	userKey    = "user-123"
	keyAttr    = "feature_flag.key"
	valueAttr  = "feature_flag.value"
	failStatus = "default value used"
)

// unsupportedEvent is an event the exporter does not handle.
type unsupportedEvent struct{}

func (unsupportedEvent) FormatInCSV(_ *template.Template) ([]byte, error) { return nil, nil }
func (unsupportedEvent) FormatInJSON() ([]byte, error)                    { return nil, nil }
func (unsupportedEvent) GetCreationDate() int64                           { return 0 }
func (unsupportedEvent) GetUserKey() string                               { return "" }
func (unsupportedEvent) GetKey() string                                   { return "" }

// event is a feature event; the fields of the exporter test are the ones it sets.
func event(modify func(*exporter.FeatureEvent)) *exporter.FeatureEvent {
	evt := &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: fixtures.ContextKindUser, UserKey: userKey,
		CreationDate: 1617970547, Key: flagKey, Variation: "on", Value: true, Version: "v1",
		Source:   fixtures.SourceServer,
		Default:  false,
		Metadata: nil,
	}
	if modify != nil {
		modify(evt)
	}

	return evt
}

// fixed returns the attributes that every event has.
func fixed(extra map[string]any) map[string]any {
	attrs := map[string]any{
		keyAttr: flagKey, "feature_flag.user_key": userKey, "feature_flag.context_kind": fixtures.ContextKindUser,
		"feature_flag.variation": "on", "feature_flag.default": false, "feature_flag.version": "v1",
		"feature_flag.source": fixtures.SourceServer, valueAttr: "true",
	}

	for key, value := range extra {
		if value == nil {
			delete(attrs, key)

			continue
		}

		attrs[key] = value
	}

	return attrs
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	assert.False(t, (&opentelemetryexporter.Exporter{}).IsBulk(), "OpenTelemetry exporter is not a bulk exporter")
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		tracerName    string
		wantScope     string
		events        []exporter.ExportableEvent
		wantAttrs     []map[string]any
		wantStatus    []codes.Code
		wantStatusMsg []string
		wantStartUnix []int64
		noProvider    bool
	}{
		{
			name: "a span per event", tracerName: "test-tracer", wantScope: "test-tracer",
			events: []exporter.ExportableEvent{
				event(nil),
				event(func(e *exporter.FeatureEvent) {
					e.UserKey, e.CreationDate, e.Key = "user-2", 1617970548, "flag-2"
					e.Variation, e.Value, e.Default, e.Version, e.Source = "B", "on", true, "v2", "PROVIDER_CACHE"
				}),
			},
			wantAttrs: []map[string]any{
				fixed(nil),
				fixed(map[string]any{
					"feature_flag.user_key": "user-2", keyAttr: "flag-2", "feature_flag.variation": "B",
					valueAttr: `"on"`, "feature_flag.default": true, "feature_flag.version": "v2",
					"feature_flag.source": "PROVIDER_CACHE",
				}),
			},
			wantStatus:    []codes.Code{codes.Ok, codes.Error},
			wantStatusMsg: []string{"", failStatus},
			wantStartUnix: []int64{1617970547, 1617970548},
		},
		{
			name: "the default tracer name", events: []exporter.ExportableEvent{event(nil)},
			wantScope: "semaphore", wantAttrs: []map[string]any{fixed(nil)},
			wantStatus: []codes.Code{codes.Ok}, wantStatusMsg: []string{""}, wantStartUnix: []int64{1617970547},
		},
		{
			name: "metadata of every type", tracerName: "t", wantScope: "t",
			events: []exporter.ExportableEvent{event(func(e *exporter.FeatureEvent) {
				e.Metadata = map[string]any{
					"team": "platform", "on": true, "count": 3, "big": int64(1 << 40), "ratio": 0.5,
					"list": []string{"a", "b"},
				}
			})},
			wantAttrs: []map[string]any{fixed(map[string]any{
				"feature_flag.metadata.team": "platform", "feature_flag.metadata.on": true,
				"feature_flag.metadata.count": int64(3), "feature_flag.metadata.big": int64(1 << 40),
				"feature_flag.metadata.ratio": 0.5, "feature_flag.metadata.list": "[a b]",
			})},
			wantStatus: []codes.Code{codes.Ok}, wantStatusMsg: []string{""}, wantStartUnix: []int64{1617970547},
		},
		{
			name: "a value that cannot be encoded has no value attribute", tracerName: "t", wantScope: "t",
			events: []exporter.ExportableEvent{event(func(e *exporter.FeatureEvent) {
				e.Value = make(chan int)
			})},
			wantAttrs:  []map[string]any{fixed(map[string]any{valueAttr: nil})},
			wantStatus: []codes.Code{codes.Ok}, wantStatusMsg: []string{""}, wantStartUnix: []int64{1617970547},
		},
		{
			name: "a nil value has no value attribute", tracerName: "t", wantScope: "t",
			events: []exporter.ExportableEvent{event(func(e *exporter.FeatureEvent) {
				e.Value = nil
			})},
			wantAttrs:  []map[string]any{fixed(map[string]any{valueAttr: nil})},
			wantStatus: []codes.Code{codes.Ok}, wantStatusMsg: []string{""}, wantStartUnix: []int64{1617970547},
		},
		{
			name: "unsupported events are ignored", tracerName: "t", wantScope: "t",
			events: []exporter.ExportableEvent{unsupportedEvent{}},
		},
		{
			name: "the global tracer provider is used without one", noProvider: true,
			events: []exporter.ExportableEvent{event(nil)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			exp := &opentelemetryexporter.Exporter{TracerName: tt.tracerName}

			if !tt.noProvider {
				exp.TracerProvider = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			}

			require.NoError(t, exp.Export(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), tt.events))

			spans := recorder.Ended()
			require.Len(t, spans, len(tt.wantAttrs))

			for i, span := range spans {
				got := map[string]any{}
				for _, attr := range span.Attributes() {
					got[string(attr.Key)] = attr.Value.AsInterface()
				}

				assert.Equal(t, spanName, span.Name())
				assert.Equal(t, tt.wantScope, span.InstrumentationScope().Name)
				assert.Equal(t, tt.wantAttrs[i], got)
				assert.Equal(t, tt.wantStatus[i], span.Status().Code)
				assert.Equal(t, tt.wantStatusMsg[i], span.Status().Description)
				assert.Equal(t, tt.wantStartUnix[i], span.StartTime().Unix())
			}
		})
	}
}
