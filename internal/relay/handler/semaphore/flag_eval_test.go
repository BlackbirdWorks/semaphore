package semaphore_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	flagEvalValidRequest = "/flag_eval/valid_request.json"
	flagOnlyForAdmin     = "flag-only-for-admin"
	testFlagRuleApply    = "test-flag-rule-apply-false"
)

const configFlagsLocation = testdataDir + configFlagsYaml

func Test_flag_eval_Handler(t *testing.T) {
	t.Parallel()

	type want struct {
		bodyFile   string
		errorMsg   string
		httpCode   int
		errorCode  int
		handlerErr bool
	}

	type args struct {
		flagKey  string
		bodyFile string
	}

	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: validFlag,
			args: args{
				flagKey:  flagOnlyForAdmin,
				bodyFile: testdataDir + flagEvalValidRequest,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/flag_eval/valid_response.json",
			},
		},
		{
			name: "Get default value if flag disable",
			args: args{
				flagKey:  "disable-flag",
				bodyFile: testdataDir + "/flag_eval/disable_flag_request.json",
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/flag_eval/disable_flag_response.json",
			},
		},
		{
			name: "Get default value with key not exist",
			args: args{
				flagKey:  "random-key-does-not-exist",
				bodyFile: testdataDir + "/flag_eval/flag_not_exist_request.json",
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/flag_eval/flag_not_exist_response.json",
			},
		},
		{
			name: "Get default value, rule not apply",
			args: args{
				flagKey:  "test-flag-rule-not-apply",
				bodyFile: testdataDir + "/flag_eval/rule_not_apply_request.json",
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/flag_eval/rule_not_apply_response.json",
			},
		},
		{
			name: "Get true value, rule apply",
			args: args{
				flagKey:  "test-flag-rule-apply",
				bodyFile: testdataDir + "/flag_eval/rule_apply_request.json",
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/flag_eval/rule_apply_response.json",
			},
		},
		{
			name: "Get false value, rule apply",
			args: args{
				flagKey:  testFlagRuleApply,
				bodyFile: testdataDir + "/flag_eval/rule_apply_false_request.json",
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/flag_eval/rule_apply_false_response.json",
			},
		},
		{
			name: invalidJSONFormat,
			args: args{
				flagKey:  testFlagRuleApply,
				bodyFile: testdataDir + "/flag_eval/invalid_json_request.json",
			},
			want: want{
				handlerErr: true,
				errorMsg:   badRequest,
				errorCode:  http.StatusBadRequest,
			},
		},
		{
			name: "No user key in payload",
			args: args{
				flagKey:  testFlagRuleApply,
				bodyFile: testdataDir + "/flag_eval/no_user_key_request.json",
			},
			want: want{
				handlerErr: false,
				bodyFile:   testdataDir + "/flag_eval/no_user_key_response.json",
				httpCode:   http.StatusOK,
			},
		},
		{
			name: "legacy user field is rejected and points to evaluationContext",
			args: args{
				flagKey:  testFlagRuleApply,
				bodyFile: testdataDir + "/flag_eval/legacy_user_request.json",
			},
			want: want{
				handlerErr: true,
				errorMsg: "assertRequest: the 'user' field is no longer supported, " +
					"send an 'evaluationContext' instead",
				errorCode: http.StatusBadRequest,
			},
		},
		{
			name: "no flag key in URL",
			args: args{
				flagKey:  "",
				bodyFile: testdataDir + flagEvalValidRequest,
			},
			want: want{
				handlerErr: true,
				errorMsg:   "impossible to find the flag key in the URL",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create config for default mode
			cfg := mock.LogExporter(mock.FileConfig(configFlagsLocation))
			flagsetManager := mock.NewDefault(t, &cfg)

			flagEval := controller.NewFlagEval(flagsetManager, &metric.Metrics{})
			rec := httptest.NewRecorder()

			// read wantBody request file
			var bodyReq io.Reader

			if tt.args.bodyFile != "" {
				bodyReqContent, readFileErr := os.ReadFile(tt.args.bodyFile)
				require.NoError(t, readFileErr, requestWantBodyFileMissing, tt.args.bodyFile)

				bodyReq = strings.NewReader(string(bodyReqContent))
			}

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				"/v1/feature/"+tt.args.flagKey+"/eval",
				bodyReq,
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", tt.args.flagKey)
			handlerErr := flagEval.Handler(rec, req)

			if tt.want.handlerErr {
				require.Error(t, handlerErr, handlerShouldReturnAn)

				he := &helper.HTTPError{}

				ok := errors.As(handlerErr, &he)
				if ok {
					assert.Equal(t, tt.want.errorCode, he.Code)
					assert.Equal(t, tt.want.errorMsg, he.Message)
				} else {
					assert.Equal(t, tt.want.errorMsg, handlerErr.Error())
				}

				return
			}

			wantBody, err := os.ReadFile(tt.want.bodyFile)
			require.NoError(t, err, impossibleTheExpectedWantBody, tt.want.bodyFile)
			assert.Equal(t, tt.want.httpCode, rec.Code, invalidHTTPCode)
			assert.JSONEq(t, string(wantBody), rec.Body.String(), invalidResponseWantBody)
		})
	}
}

func Test_flag_eval_Handler_FlagEvaluationMetric(t *testing.T) {
	t.Parallel()

	const (
		metricName   = "semaphore_flag_evaluations_total"
		metricHeader = "# HELP " + metricName + " Counter events for number of flag evaluation.\n" +
			"# TYPE " + metricName + " counter\n"
	)

	tests := []struct {
		name     string
		bodyFile string
		want     string
		flagKeys []string
	}{
		{
			name:     "should use the flag key as label if the flag exists",
			flagKeys: []string{flagOnlyForAdmin, flagOnlyForAdmin, "test-flag-rule-apply"},
			bodyFile: testdataDir + flagEvalValidRequest,
			want: metricHeader +
				metricName + "{flag_name=\"flag-only-for-admin\"} 2\n" +
				metricName + "{flag_name=\"test-flag-rule-apply\"} 1\n",
		},
		{
			name:     "should use the same label for all the flags that do not exist",
			flagKeys: []string{"unknown-flag-1", "unknown-flag-2", "unknown-flag-3"},
			bodyFile: testdataDir + "/flag_eval/flag_not_exist_request.json",
			want:     metricHeader + metricName + "{flag_name=\"FLAG_NOT_FOUND\"} 3\n",
		},
		{
			name:     "should not count a request that is not evaluated",
			flagKeys: []string{flagOnlyForAdmin, "unknown-flag"},
			bodyFile: testdataDir + "/flag_eval/invalid_json_request.json",
			want:     "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := mock.FileConfig(configFlagsLocation)
			flagsetManager := mock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			flagEval := controller.NewFlagEval(flagsetManager, metrics)

			bodyReqContent, err := os.ReadFile(tt.bodyFile)
			require.NoError(t, err, "request body file missing %s", tt.bodyFile)

			for _, flagKey := range tt.flagKeys {
				req := httptest.NewRequestWithContext(t.Context(),
					http.MethodPost, "/v1/feature/"+flagKey+"/eval", strings.NewReader(string(bodyReqContent)))
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
				req.SetPathValue("flagKey", flagKey)
				_ = flagEval.Handler(httptest.NewRecorder(), req)
			}

			assert.NoError(t, testutil.GatherAndCompare(metrics.Registry, strings.NewReader(tt.want), metricName))
		})
	}
}

// formattedValue counts how many times it is formatted for the span attribute.
type formattedValue struct {
	Name      string `json:"name"`
	formatted atomic.Int64
}

func (v *formattedValue) String() string {
	v.formatted.Add(1)

	return "formatted-value"
}

// valueFlagSet answers every evaluation with the same value.
type valueFlagSet struct {
	service.FlagSet

	value *formattedValue
}

func (s *valueFlagSet) RawVariation(
	_ context.Context, _ string, _ ffcontext.Context, _ any,
) (coremodel.RawVarResult, error) {
	return coremodel.RawVarResult{
		Value:         s.value,
		VariationType: "v1",
		Reason:        "STATIC",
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

// namedResolver counts the lookups of the flag set name.
type namedResolver struct {
	*mock.Resolver

	nameLookups atomic.Int64
}

func (r *namedResolver) FlagSetName(apiKey string) (string, error) {
	r.nameLookups.Add(1)

	got, err := r.Resolver.FlagSetName(apiKey)
	if err != nil {
		return got, fmt.Errorf("flag set name: %w", err)
	}

	return got, nil
}

// The span attributes of the evaluation, the value among them, are built only when the span records.
func TestFlagEval_SpanAttributes(t *testing.T) {
	// the tracer provider is global: this test cannot run in parallel with the others that set it
	t.Setenv("SEMAPHORE_TEST_SERIAL", "tracer-provider")

	tests := []struct {
		sampler       sdktrace.Sampler
		wantAttrs     map[string]string
		name          string
		wantFormatted int64
		wantLookups   int64
		wantSpans     int
	}{
		{
			name: "recording span", sampler: sdktrace.AlwaysSample(), wantFormatted: 1, wantLookups: 1, wantSpans: 1,
			wantAttrs: map[string]string{
				"flagEvaluation.value":       "formatted-value",
				"flagEvaluation.flagSetName": "default",
			},
		},
		{name: "sampled out span", sampler: sdktrace.NeverSample(), wantFormatted: 0, wantSpans: 0},
	}

	for i := range tests {
		tt := &tests[i]

		exporter := tracetest.NewInMemoryExporter()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(tt.sampler))
		previous := otel.GetTracerProvider()

		otel.SetTracerProvider(provider)
		t.Cleanup(func() { otel.SetTracerProvider(previous) })

		value := &formattedValue{}
		resolver := &namedResolver{
			Resolver: &mock.Resolver{Set: &valueFlagSet{value: value}, Name: "default", Default: true},
		}
		ctrl := controller.NewFlagEval(resolver, &metric.Metrics{})

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/feature/test-flag/eval",
			strings.NewReader(`{"evaluationContext":{"targetingKey":"user-1"},"defaultValue":false}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
		req.SetPathValue("flagKey", "test-flag")

		rec := httptest.NewRecorder()
		require.NoError(t, ctrl.Handler(rec, req), tt.name)
		require.Equal(t, http.StatusOK, rec.Code, tt.name)

		assert.Equal(t, tt.wantFormatted, value.formatted.Load(), tt.name)
		assert.Equal(t, tt.wantLookups, resolver.nameLookups.Load(), tt.name)

		spans := exporter.GetSpans()
		require.Len(t, spans, tt.wantSpans, tt.name)

		if tt.wantSpans == 0 {
			continue
		}

		got := map[string]string{}

		for _, attr := range spans[0].Attributes {
			switch attr.Key {
			case attribute.Key("flagEvaluation.value"), attribute.Key("flagEvaluation.flagSetName"):
				got[string(attr.Key)] = attr.Value.AsString()
			}
		}

		assert.Equal(t, tt.wantAttrs, got, tt.name)
	}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*valueFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

const (
	arrayFlag    = "array-flag"
	arrayVariant = "Default"
	splicedValue = `["spliced"]`
	evalRequest  = `{"evaluationContext":{"key":"u","custom":{}},"defaultValue":false}`
)

// encodedSet is a flag set that stores the encoding of one variation: a value that the handlers can only have taken
// from the stored bytes (it is not what the flag holds).
type encodedSet struct {
	service.FlagSet

	stored flagstate.EncodedValue
}

func (e encodedSet) EncodedValue(flagKey, variation string) flagstate.EncodedValue {
	if flagKey == arrayFlag && variation == arrayVariant {
		return e.stored
	}

	return flagstate.EncodedValue{}
}

func encodedResolver(t *testing.T) *mock.Resolver {
	t.Helper()

	cfg := mock.FileConfig(configFlagsLocation)
	manager := mock.NewDefault(t, &cfg)

	set, err := manager.FlagSet("")
	require.NoError(t, err)

	stored, err := flagstate.EncodeValue([]any{"spliced"})
	require.NoError(t, err)

	return &mock.Resolver{Set: encodedSet{FlagSet: set, stored: stored}}
}

func TestEncodedValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		flag       string
		wantBody   string
		wantAbsent string
	}{
		{name: "flag eval takes the stored bytes", flag: arrayFlag, wantBody: `"value":` + splicedValue},
		{name: "flag eval of a flag with none stored encodes the value", flag: "number-flag", wantBody: `"value":`,
			wantAbsent: splicedValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctrl := controller.NewFlagEval(encodedResolver(t), &metric.Metrics{})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/feature/"+tt.flag+"/eval",
				strings.NewReader(evalRequest))
			req.SetPathValue("flagKey", tt.flag)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.Handler(rec, req))
			assert.Contains(t, rec.Body.String(), tt.wantBody)

			if tt.wantAbsent != "" {
				assert.NotContains(t, rec.Body.String(), tt.wantAbsent)
			}
		})
	}

	t.Run("all flags takes the stored bytes of the flag that has them", func(t *testing.T) {
		t.Parallel()

		ctrl := controller.NewAllFlags(encodedResolver(t), &metric.Metrics{})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags",
			strings.NewReader(`{"evaluationContext":{"key":"u","custom":{}}}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		require.NoError(t, ctrl.Handler(rec, req))
		assert.Equal(t, 1, strings.Count(rec.Body.String(), splicedValue), "the stored bytes, once")
		assert.Contains(t, rec.Body.String(), `"number-flag":{"value":`)
	})
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (e encodedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Values: e}
}
