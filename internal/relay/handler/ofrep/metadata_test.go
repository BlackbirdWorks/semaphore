package ofrep_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const nestedMetadataFlags = `f:
  variations: {on: true}
  defaultRule: {variation: on}
  metadata: {team: payments, revision: 3, experimental: false, labels: {a: 1}, owners: [x, y], none: null}
`

// reasonStatic is the reason of the evaluations of the stub.
const reasonStatic = "STATIC"

const (
	betaFlag   = "beta"
	statusKey  = "semaphore_segmentStatus"
	storeError = "STORE_ERROR"
)

const segmentFlags = `
beta:
  variations:
    on: true
    off: false
  targeting:
    - name: members
      query: targetingKey in segment("beta")
      variation: on
  defaultRule:
    variation: off
own:
  variations:
    on: true
    off: false
  metadata:
    semaphore_segmentStatus: its-own
  defaultRule:
    variation: on
plain:
  variations:
    on: true
    off: false
  defaultRule:
    variation: on
`

var errSegmentStoreDown = errors.New("the store is down")

// spanStubFlagSet keeps the span that the context of an evaluation carries.
type spanStubFlagSet struct {
	service.FlagSet

	spans chan trace.SpanContext
}

// formattedValue counts how many times it is formatted for the span attribute.
type formattedValue struct {
	// Label is the one field that the answer encodes: a value with no exported field cannot be encoded.
	Label     string `json:"label"`
	formatted atomic.Int64
}

// valueFlagSet answers every evaluation with the same value.
type valueFlagSet struct {
	service.FlagSet

	value *formattedValue
}

type reasonStubFlagSet struct {
	service.FlagSet

	reason    flagdef.ResolutionReason
	errorCode flagdef.ErrorCode
}

type downSegmentProvider struct{ segment.NoCapabilities }

// The pinned document types every metadata entry as a boolean, a string or a number: the entries that hold an object,
// a list or null are not sent, in a single and in a bulk evaluation, and the metadata of the flag keeps them.
func TestEvaluationMetadataHoldsOnlyWhatTheDocumentAllows(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "flags.yaml")
	require.NoError(t, os.WriteFile(path, []byte(nestedMetadataFlags), 0o600))

	cfg := relaymock.FileConfig(path)
	resolver := relaymock.NewDefault(t, &cfg)
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

	want := map[string]any{"team": "payments", "revision": float64(3), "experimental": false}

	send := func(target string, single bool) map[string]any {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target,
			strings.NewReader(`{"context":{"targetingKey":"u"}}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
		req.SetPathValue("flagKey", "f")

		rec := httptest.NewRecorder()
		if single {
			require.NoError(t, ctrl.Evaluate(rec, req))
		} else {
			require.NoError(t, ctrl.BulkEvaluate(rec, req))
		}

		require.Equal(t, http.StatusOK, rec.Code)

		var body map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body, jsonkit.Lenient()))

		if single {
			return body
		}

		//nolint:errcheck // optional type assertion in test fake or helper
		flags, _ := body["flags"].([]any)
		require.Len(t, flags, 1)

		//nolint:errcheck // optional type assertion in test fake or helper
		item, _ := flags[0].(map[string]any)

		return item
	}

	// twice each: an evaluation must not leave a trace in the next
	for range 2 {
		for _, single := range []bool{true, false} {
			item := send("/ofrep/v1/evaluate/flags/f", single)
			//nolint:errcheck // optional type assertion in test fake or helper
			got, _ := item["metadata"].(map[string]any)
			assert.Subset(t, got, want, "single: %t", single)

			for _, dropped := range []string{"labels", "owners", "none"} {
				assert.NotContains(t, got, dropped, "single: %t", single)
			}
		}
	}

	flags, err := relaymock.Engine{Client: resolver.Client("default")}.GetFlagsFromCache()
	require.NoError(t, err)
	assert.Contains(t, flags["f"].GetMetadata(), "labels", "the metadata of the flag is not changed")
	assert.Contains(t, flags["f"].GetMetadata(), "owners")
}

func (s *spanStubFlagSet) RawVariation(
	ctx context.Context, _ string, _ ffcontext.Context, _ any,
) (coremodel.RawVarResult, error) {
	s.spans <- trace.SpanContextFromContext(ctx)

	return coremodel.RawVarResult{
		MetadataOwned: false,
		Value:         true,
		VariationType: "v1",
		Reason:        reasonStatic,
		TrackEvents:   false,
		Failed:        false,
		Version:       "",
		ErrorCode:     "",
		ErrorDetails:  "",
		Cacheable:     false,
		Metadata:      nil,
		SegmentStatus: 0,
	}, nil
}

func (s *spanStubFlagSet) AllFlagsState(ctx context.Context, _ ffcontext.Context) flagstate.AllFlags {
	s.spans <- trace.SpanContextFromContext(ctx)

	return flagstate.NewAllFlags()
}

// The evaluation gets the context of the span of the handler, so that the lookups of the segments are its children.
func TestEvaluationContextCarriesTheSpanOfTheHandler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		path     string
		wantSpan string
	}{
		{name: "OFREP single", path: ofrepEvaluatePrefix + "test-flag", wantSpan: "flagEvaluation"},
		{name: "OFREP bulk", path: "/ofrep/v1/evaluate/flags", wantSpan: "AllFlagsState"},
	}

	for i := range tests {
		tt := &tests[i]

		exporter := tracetest.NewInMemoryExporter()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
		providers := tracing.New(provider, nil, nil)

		stub := &spanStubFlagSet{spans: make(chan trace.SpanContext, 1)}
		resolver := &relaymock.Resolver{Set: stub, Name: "default", Default: true}
		ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{}, ofrep.WithTracing(providers))
		mux := http.NewServeMux()
		mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
		mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path,
			strings.NewReader(`{"context":{"targetingKey":"user-1"}}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
		mux.ServeHTTP(httptest.NewRecorder(), req)

		got := <-stub.spans
		spans := exporter.GetSpans()
		require.Len(t, spans, 1, tt.name)
		assert.Equal(t, tt.wantSpan, spans[0].Name, tt.name)
		assert.Equal(t, spans[0].SpanContext.SpanID(), got.SpanID(), tt.name)
		assert.Equal(t, spans[0].SpanContext.TraceID(), got.TraceID(), tt.name)
	}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*spanStubFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

func (v *formattedValue) String() string {
	v.formatted.Add(1)

	return "formatted-value"
}

func (s *valueFlagSet) RawVariation(
	_ context.Context, _ string, _ ffcontext.Context, _ any,
) (coremodel.RawVarResult, error) {
	return coremodel.RawVarResult{
		MetadataOwned: false,
		Value:         s.value,
		VariationType: "v1",
		Reason:        reasonStatic,
		TrackEvents:   false,
		Failed:        false,
		Version:       "",
		ErrorCode:     "",
		ErrorDetails:  "",
		Cacheable:     false,
		Metadata:      nil,
		SegmentStatus: 0,
	}, nil
}

// The value of the flag is flag content: it is never formatted for a span and never an attribute of it.
func TestEvaluate_SpanHasNoValueAttribute(t *testing.T) {
	t.Parallel()

	tests := []struct {
		sampler       sdktrace.Sampler
		name          string
		wantValueAttr string
		wantFormatted int64
		wantSpans     int
	}{
		{
			name: "recording span", sampler: sdktrace.AlwaysSample(),
			wantFormatted: 0, wantSpans: 1, wantValueAttr: "",
		},
		{name: "sampled out span", sampler: sdktrace.NeverSample(), wantFormatted: 0, wantSpans: 0},
	}

	for i := range tests {
		tt := &tests[i]

		exporter := tracetest.NewInMemoryExporter()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(tt.sampler))
		providers := tracing.New(provider, nil, nil)

		value := &formattedValue{}
		resolver := &relaymock.Resolver{Set: &valueFlagSet{value: value}, Default: true}
		ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{}, ofrep.WithTracing(providers))
		mux := http.NewServeMux()
		mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, ofrepEvaluatePrefix+"test-flag",
			strings.NewReader(`{"context":{"targetingKey":"user-1"}}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, tt.name)

		assert.Equal(t, tt.wantFormatted, value.formatted.Load(), tt.name)

		spans := exporter.GetSpans()
		require.Len(t, spans, tt.wantSpans, tt.name)

		if tt.wantSpans == 0 {
			continue
		}

		var got string

		found := false

		for _, attr := range spans[0].Attributes {
			if attr.Key == attribute.Key("flagEvaluation.value") {
				got, found = attr.Value.AsString(), true
			}
		}

		assert.False(t, found, tt.name)
		assert.Equal(t, tt.wantValueAttr, got, tt.name)
	}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*valueFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

func (s *reasonStubFlagSet) RawVariation(
	_ context.Context,
	_ string,
	_ ffcontext.Context,
	_ any,
) (coremodel.RawVarResult, error) {
	return coremodel.RawVarResult{
		MetadataOwned: false,
		Value:         true,
		VariationType: "v1",
		Reason:        s.reason,
		ErrorCode:     s.errorCode,
		TrackEvents:   false,
		Failed:        false,
		Version:       "",
		ErrorDetails:  "",
		Cacheable:     false,
		Metadata:      nil,
		SegmentStatus: 0,
	}, nil
}

func (s *reasonStubFlagSet) AllFlagsState(_ context.Context, _ ffcontext.Context) flagstate.AllFlags {
	all := flagstate.NewAllFlags()
	all.AddFlag("test-flag", &flagstate.FlagState{
		Value:         true,
		VariationType: "v1",
		Reason:        s.reason,
		ErrorCode:     s.errorCode,
		Timestamp:     0,
		TrackEvents:   false,
		Failed:        false,
		ErrorDetails:  "",
		Metadata:      nil,
		SegmentStatus: 0,
	})

	return all
}

func Test_OFREPReasonMapping_AllEngineReasons(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		reason            flagdef.ResolutionReason
		errorCode         flagdef.ErrorCode
		wantSingleReason  string
		wantBulkReason    string
		wantBulkErrorCode flagdef.ErrorCode
		wantSingleStatus  int
		wantOmitValue     bool
	}{
		{
			name:             "STATIC stays STATIC",
			reason:           flagdef.ReasonStatic,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonStatic,
			wantBulkReason:   flagdef.ReasonStatic,
		},
		{
			name:             "DEFAULT maps to TARGETING_MATCH",
			reason:           flagdef.ReasonDefault,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonTargetingMatch,
			wantBulkReason:   flagdef.ReasonTargetingMatch,
		},
		{
			name:             "TARGETING_MATCH stays TARGETING_MATCH",
			reason:           flagdef.ReasonTargetingMatch,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonTargetingMatch,
			wantBulkReason:   flagdef.ReasonTargetingMatch,
		},
		{
			name:             "SPLIT stays SPLIT",
			reason:           flagdef.ReasonSplit,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonSplit,
			wantBulkReason:   flagdef.ReasonSplit,
		},
		{
			name:             "TARGETING_MATCH_SPLIT maps to SPLIT",
			reason:           flagdef.ReasonTargetingMatchSplit,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonSplit,
			wantBulkReason:   flagdef.ReasonSplit,
		},
		{
			name:             "DISABLED stays DISABLED and omits value",
			reason:           flagdef.ReasonDisabled,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonDisabled,
			wantBulkReason:   flagdef.ReasonDisabled,
			wantOmitValue:    true,
		},
		{
			name:             "UNKNOWN stays UNKNOWN",
			reason:           flagdef.ReasonUnknown,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonUnknown,
			wantBulkReason:   flagdef.ReasonUnknown,
		},
		{
			name:             "OFFLINE maps to UNKNOWN",
			reason:           flagdef.ReasonOffline,
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonUnknown,
			wantBulkReason:   flagdef.ReasonUnknown,
		},
		{
			name:              "ERROR returns 400 on single and stays ERROR on bulk",
			reason:            flagdef.ReasonError,
			errorCode:         flagdef.ErrorCodeGeneral,
			wantSingleStatus:  http.StatusBadRequest,
			wantBulkReason:    flagdef.ReasonError,
			wantBulkErrorCode: flagdef.ErrorCodeGeneral,
			wantOmitValue:     true,
		},
		{
			name:             "empty reason maps to UNKNOWN",
			reason:           "",
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonUnknown,
			wantBulkReason:   flagdef.ReasonUnknown,
		},
		{
			name:             "unrecognized reason maps to UNKNOWN",
			reason:           "UNEXPECTED_REASON",
			wantSingleStatus: http.StatusOK,
			wantSingleReason: flagdef.ReasonUnknown,
			wantBulkReason:   flagdef.ReasonUnknown,
		},
	}

	const reqBody = `{"context":{"targetingKey":"user-1"}}`

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resolver := &relaymock.Resolver{
				Set: &reasonStubFlagSet{
					reason:    tt.reason,
					errorCode: tt.errorCode,
				},
				Name:    "default",
				Default: true,
			}
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

			singleReq := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				ofrepEvaluatePrefix+"test-flag",
				strings.NewReader(reqBody),
			)
			singleReq.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			singleRec := httptest.NewRecorder()
			mux.ServeHTTP(singleRec, singleReq)
			require.Equal(t, tt.wantSingleStatus, singleRec.Code)

			if tt.wantSingleStatus == http.StatusOK {
				var rawSingle map[string]any
				require.NoError(t, json.Unmarshal(singleRec.Body.Bytes(), &rawSingle, jsonkit.Lenient()))
				assert.Equal(t, tt.wantSingleReason, rawSingle["reason"])

				if tt.wantOmitValue {
					assert.NotContains(t, rawSingle, "value")
				} else {
					assert.Equal(t, true, rawSingle["value"])
				}
			} else {
				var errResp model.OFREPEvaluateResponseError
				require.NoError(t, json.Unmarshal(singleRec.Body.Bytes(), &errResp, jsonkit.Lenient()))
				assert.Equal(t, tt.errorCode, errResp.ErrorCode)
			}

			bulkReq := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				fixtures.OFREPEvaluateFlagsPath,
				strings.NewReader(reqBody),
			)
			bulkReq.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			bulkRec := httptest.NewRecorder()
			require.NoError(t, ctrl.BulkEvaluate(bulkRec, bulkReq))
			require.Equal(t, http.StatusOK, bulkRec.Code)

			var bulkRaw struct {
				Flags []map[string]any `json:"flags"`
			}
			require.NoError(t, json.Unmarshal(bulkRec.Body.Bytes(), &bulkRaw, jsonkit.Lenient()))
			require.Len(t, bulkRaw.Flags, 1)
			assert.Equal(t, tt.wantBulkReason, bulkRaw.Flags[0]["reason"])

			if tt.wantOmitValue {
				assert.NotContains(t, bulkRaw.Flags[0], "value")
			} else {
				assert.Equal(t, true, bulkRaw.Flags[0]["value"])
			}

			if tt.wantBulkErrorCode != "" {
				assert.Equal(t, tt.wantBulkErrorCode, bulkRaw.Flags[0]["errorCode"])
			}
		})
	}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*reasonStubFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

func (downSegmentProvider) Contains(context.Context, []segment.Lookup) error {
	return errSegmentStoreDown
}

// The evaluation responses carry semaphore_segmentStatus when an evaluation used a segment and the lookups were not
// healthy; an evaluation without a segment, and a healthy one, have the metadata of before.
func TestSegmentStatusInTheResponses(t *testing.T) {
	t.Parallel()

	// wantBeta is the status that the beta flag (the one with a segment) carries, in the single and in the bulk
	// response; the other flags never carry one of the relay.
	tests := []struct {
		provider segment.Provider
		name     string
		flag     string
		wantBeta string
		opts     []ofrep.Option
	}{
		{name: "store error", flag: betaFlag, provider: downSegmentProvider{}, wantBeta: storeError},
		{name: "not configured", flag: betaFlag, wantBeta: "NOT_CONFIGURED"},
		{
			name: "healthy is not reported", flag: betaFlag,
			provider: segment.NewMemoryProvider(map[string][]string{"beta": {"user"}}),
		},
		{name: "a flag without a segment", flag: "plain", provider: downSegmentProvider{}, wantBeta: storeError},
		{
			name:     "a flag with metadata of its own",
			flag:     "own",
			provider: downSegmentProvider{},
			wantBeta: storeError,
		},
		{
			name: "legacy metadata only", flag: betaFlag, provider: downSegmentProvider{},
			opts: []ofrep.Option{ofrep.WithLegacyMetadataOnly(true)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "flags.yaml")
			require.NoError(t, os.WriteFile(path, []byte(segmentFlags), 0o600))

			cfg := relaymock.FileConfig(path)
			cfg.SegmentProvider = tt.provider
			manager := relaymock.NewDefault(t, &cfg)
			ctrl := ofrep.NewOFREPEvaluate(manager, &metric.Metrics{}, ofrep.EventStream{}, tt.opts...)
			body := `{"context": {"targetingKey": "user"}}`

			single := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/ofrep/v1/evaluate/flags/"+tt.flag, strings.NewReader(body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
			mux.ServeHTTP(single, req)
			require.Equal(t, http.StatusOK, single.Code, single.Body.String())

			var one evaluateResponse
			require.NoError(t, json.Unmarshal(single.Body.Bytes(), &one, jsonkit.Lenient()))
			assertBulk(t, wantFor(tt.flag, tt.wantBeta), tt.flag, one.Metadata)

			bulk := httptest.NewRecorder()
			bulkReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/ofrep/v1/evaluate/flags", strings.NewReader(body))
			bulkReq.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			require.NoError(t, ctrl.BulkEvaluate(bulk, bulkReq))

			var all model.OFREPBulkEvaluateSuccessResponse
			require.NoError(t, json.Unmarshal(bulk.Body.Bytes(), &all, jsonkit.Lenient()))

			seen := map[string]bool{}

			for i := range all.Flags {
				seen[all.Flags[i].Key] = true
				assertBulk(t, wantFor(all.Flags[i].Key, tt.wantBeta), all.Flags[i].Key, all.Flags[i].Metadata)
			}

			assert.True(t, seen[betaFlag] && seen["plain"] && seen["own"], "the bulk response has every flag: %v", seen)
		})
	}
}

func assertStatus(t *testing.T, want string, metadata map[string]any, flag string) {
	t.Helper()

	if want == "" {
		assert.NotContains(t, metadata, statusKey, flag)

		return
	}

	assert.Equal(t, want, metadata[statusKey], flag)
}

// assertBulk checks the status of a flag of a response: the flag with metadata of its own keeps its value.
func assertBulk(t *testing.T, want, flag string, metadata map[string]any) {
	t.Helper()

	if flag == "own" {
		assert.Equal(t, "its-own", metadata[statusKey], "a flag's own metadata is never removed or replaced")

		return
	}

	assertStatus(t, want, metadata, flag)
}

// wantFor is the status that a flag carries: only the beta flag has a segment.
func wantFor(flag, wantBeta string) string {
	if flag == betaFlag {
		return wantBeta
	}

	return ""
}
