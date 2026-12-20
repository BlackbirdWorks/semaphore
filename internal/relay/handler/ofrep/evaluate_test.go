package ofrep_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	failedToCreateFlagset   = "failed to create flagset manager"
	numberFlag              = "number-flag"
	ofrepInvalidContextJSON = "/ofrep/invalid_context.json"
	ofrepNoTargetingKey     = "/ofrep/no_targeting_key_context.json"
	ofrepEvaluatePrefix     = "/ofrep/v1/evaluate/flags/"
	ofrepValidRequestJSON   = "/ofrep/valid_request.json"
	postOfrepVOneEvaluate   = "POST /ofrep/v1/evaluate/flags/{flagKey...}"
	sse                     = "sse"
	targetingKeyRule        = "targeting-key-rule"
)

const (
	testdataDir         = "../../testdata"
	configFlagsLocation = testdataDir + "/semaphore/config_flags.yaml"
)

func Test_Bulk_Evaluation(t *testing.T) {
	t.Parallel()

	type want struct {
		bodyFile   string
		errorMsg   string
		httpCode   int
		errorCode  int
		handlerErr bool
	}

	type args struct {
		bodyFile            string
		configFlagsLocation string
	}

	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "valid flag",
			args: args{
				bodyFile:            testdataDir + ofrepValidRequestJSON,
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/ofrep/responses/valid_response.json",
			},
		},
		{
			name: "specify flag list in context",
			args: args{
				bodyFile:            testdataDir + "/ofrep/valid_request_specify_flags.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/ofrep/responses/valid_response_specify_flags.json",
			},
		},
		{
			name: "Invalid context",
			args: args{
				bodyFile:            testdataDir + ofrepInvalidContextJSON,
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusBadRequest,
				bodyFile: testdataDir + "/ofrep/responses/invalid_context.json",
			},
		},
		{
			name: "Empty body",
			args: args{
				bodyFile:            testdataDir + "/ofrep/empty_body.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusBadRequest,
				bodyFile: testdataDir + "/ofrep/responses/empty_body.json",
			},
		},
		{
			name: "Nil context",
			args: args{
				bodyFile:            testdataDir + "/ofrep/nil_context.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusBadRequest,
				bodyFile: testdataDir + "/ofrep/responses/nil_context.json",
			},
		},
		{
			name: "No Targeting Key in context",
			// in this case we don't have a targetingKey, so we will evaluate the flags individually
			// if the flag requires bucketing, we will return a targeting key missing error
			args: args{
				bodyFile:            testdataDir + ofrepNoTargetingKey,
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/ofrep/responses/no_targeting_key_context.json",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create flagset manager with configuration
			cfg := relaymock.FileConfig(tt.args.configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
			rec := httptest.NewRecorder()

			// read wantBody request file
			var bodyReq io.Reader

			if tt.args.bodyFile != "" {
				bodyReqContent, readFileErr := os.ReadFile(tt.args.bodyFile)
				require.NoError(t, readFileErr, "request wantBody file missing %s", tt.args.bodyFile)

				bodyReq = strings.NewReader(string(bodyReqContent))
			}

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				fixtures.OFREPEvaluateFlagsPath,
				bodyReq,
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			handlerErr := ctrl.BulkEvaluate(rec, req)

			if tt.want.handlerErr {
				require.Error(t, handlerErr, "handler should return an error")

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

			require.NoError(t, err, "Impossible the expected wantBody file %s", tt.want.bodyFile)
			assert.Equal(t, tt.want.httpCode, rec.Code, "Invalid HTTP Code")
			assert.JSONEq(t, string(wantBody), rec.Body.String(), "Invalid response wantBody")
		})
	}
}

func Test_Bulk_Evaluation_EventStreams(t *testing.T) {
	t.Parallel()

	type args struct {
		headers     map[string]string
		eventStream ofrep.EventStream
	}

	tests := []struct {
		name string
		want []model.OFREPEventStream
		args args
	}{
		{
			name: "disabled when no base URL is configured",
			args: args{},
			want: nil,
		},
		{
			name: "base URL and inactivity delay from the configuration",
			args: args{
				eventStream: mustEventStream(t, "https://gofeatureflag.example.com/", 60),
			},
			want: []model.OFREPEventStream{
				{
					Type:               sse,
					URL:                "https://gofeatureflag.example.com/stream/v1/sse/flag/change",
					InactivityDelaySec: 60,
				},
			},
		},
		{
			name: "base URL with a path prefix",
			args: args{
				eventStream: mustEventStream(t, "https://example.com/goff", 0),
			},
			want: []model.OFREPEventStream{
				{Type: sse, URL: "https://example.com/goff/stream/v1/sse/flag/change"},
			},
		},
		{
			name: "API key from the X-API-Key header",
			args: args{
				eventStream: mustEventStream(t, "https://example.com", 0),
				headers:     map[string]string{"X-API-Key": testsecret.Decode("bXkta2V5")},
			},
			want: []model.OFREPEventStream{
				{
					Type: sse,
					URL:  "https://example.com/stream/v1/sse/flag/change?apiKey=" + testsecret.Decode("bXkta2V5"),
				},
			},
		},
		{
			name: "API key from the Authorization header is escaped",
			args: args{
				eventStream: mustEventStream(t, "https://example.com", 0),
				headers:     map[string]string{"Authorization": "Bearer my key&x=1"},
			},
			want: []model.OFREPEventStream{
				{
					Type: sse,
					URL: "https://example.com/stream/v1/sse/flag/change?apiKey=" + testsecret.Decode(
						"bXkra2V5JTI2eCUzRDE=",
					),
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.FileConfig(configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, tt.args.eventStream)
			body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
			require.NoError(t, err)

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				fixtures.OFREPEvaluateFlagsPath,
				strings.NewReader(string(body)),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			for k, v := range tt.args.headers {
				req.Header.Set(k, v)
			}

			rec := httptest.NewRecorder()

			require.NoError(t, ctrl.BulkEvaluate(rec, req))
			assert.Equal(t, http.StatusOK, rec.Code)

			var got model.OFREPBulkEvaluateSuccessResponse
			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &got, jsonkit.Lenient()))
			assert.Equal(t, tt.want, got.EventStreams)
		})
	}
}

func Test_Evaluate(t *testing.T) {
	t.Parallel()

	type want struct {
		bodyFile string
		httpCode int
	}

	type args struct {
		bodyFile            string
		configFlagsLocation string
		flagKey             string
	}

	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "flag key with an escaped reserved character",
			args: args{
				bodyFile:            testdataDir + ofrepValidRequestJSON,
				configFlagsLocation: testdataDir + "/ofrep/config_flags_special_chars.yaml",
				flagKey:             "team%3Acheckout",
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/ofrep/responses/valid_evaluation_special_chars.json",
			},
		},
		{
			name: "valid evaluation",
			args: args{
				bodyFile:            testdataDir + ofrepValidRequestJSON,
				configFlagsLocation: configFlagsLocation,
				flagKey:             numberFlag,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/ofrep/responses/valid_evaluation.json",
			},
		},
		{
			name: "Invalid context",
			args: args{
				bodyFile:            testdataDir + ofrepInvalidContextJSON,
				configFlagsLocation: configFlagsLocation,
				flagKey:             numberFlag,
			},
			want: want{
				httpCode: http.StatusBadRequest,
				bodyFile: testdataDir + "/ofrep/responses/invalid_context_with_key.json",
			},
		},
		{
			name: "Nil context",
			args: args{
				bodyFile:            testdataDir + "/ofrep/nil_context.json",
				configFlagsLocation: configFlagsLocation,
				flagKey:             numberFlag,
			},
			want: want{
				httpCode: http.StatusBadRequest,
				bodyFile: testdataDir + "/ofrep/responses/nil_context_with_key.json",
			},
		},
		{
			name: "No Targeting Key for bucketing-required flag - should return 400 from core evaluation",
			args: args{
				bodyFile:            testdataDir + ofrepNoTargetingKey,
				configFlagsLocation: configFlagsLocation,
				flagKey:             numberFlag, // This flag has percentage rules, requires bucketing
			},
			want: want{
				httpCode: http.StatusBadRequest,
				bodyFile: testdataDir + "/ofrep/responses/no_targeting_key_bucketing_flag.json",
			},
		},
		{
			name: "No Targeting Key for non-bucketing flag - should succeed",
			args: args{
				bodyFile:            testdataDir + ofrepNoTargetingKey,
				configFlagsLocation: configFlagsLocation,
				flagKey:             targetingKeyRule, // This flag has no percentages, doesn't require bucketing
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/ofrep/responses/no_targeting_key_static_flag.json",
			},
		},
		{
			name: "Percentage-based rule in flag without targeting key should return 400 error",
			args: args{
				bodyFile:            testdataDir + ofrepNoTargetingKey,
				configFlagsLocation: configFlagsLocation,
				flagKey:             "flag-only-for-admin", // This flag has percentage rules, requires bucketing
			},
			want: want{
				httpCode: http.StatusBadRequest, // Core evaluation returns 400 for missing targeting key
				bodyFile: testdataDir + "/ofrep/responses/percentage_flag_no_key_error.json",
			},
		},
		{
			name: "Empty flag key",
			args: args{
				bodyFile:            testdataDir + ofrepValidRequestJSON,
				configFlagsLocation: configFlagsLocation,
				flagKey:             "",
			},
			want: want{
				// the router answers 404 before the handler when the key is missing, the handler still
				// refuses an empty key.
				httpCode: http.StatusBadRequest,
				bodyFile: testdataDir + "/ofrep/responses/empty_key.json",
			},
		},
		{
			name: "targeting using the field targetingKey in the rules",
			args: args{
				bodyFile:            testdataDir + "/ofrep/valid_targeting_key_query_request.json",
				configFlagsLocation: configFlagsLocation,
				flagKey:             targetingKeyRule,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/ofrep/responses/valid_targeting_key_query_response.json",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create flagset manager with configuration
			cfg := relaymock.FileConfig(tt.args.configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

			rec := httptest.NewRecorder()

			flagKey := tt.args.flagKey

			// read wantBody request file
			var bodyReq io.Reader

			if tt.args.bodyFile != "" {
				bodyReqContent, readFileErr := os.ReadFile(tt.args.bodyFile)
				require.NoError(t, readFileErr, "request wantBody file missing %s", tt.args.bodyFile)

				bodyReq = strings.NewReader(string(bodyReqContent))
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, ofrepEvaluatePrefix+flagKey, bodyReq)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			mux.ServeHTTP(rec, req)

			wantBody, err := os.ReadFile(tt.want.bodyFile)
			require.NoError(t, err, "Impossible the expected wantBody file %s", tt.want.bodyFile)
			assert.Equal(t, tt.want.httpCode, rec.Code, "Invalid HTTP Code")
			assert.JSONEq(t, string(wantBody), rec.Body.String(), "Invalid response wantBody")
		})
	}
}

func Test_Evaluate_FlagEvaluationMetric(t *testing.T) {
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
		// cancelled is a request whose context has ended: no client received its answer
		cancelled bool
	}{
		{
			name:     "should use the flag key as label if the flag exists",
			flagKeys: []string{numberFlag, numberFlag, targetingKeyRule},
			bodyFile: testdataDir + ofrepValidRequestJSON,
			want: metricHeader +
				metricName + "{flag_name=\"number-flag\"} 2\n" +
				metricName + "{flag_name=\"targeting-key-rule\"} 1\n",
		},
		{
			name:     "should use the same label for all the flags that do not exist",
			flagKeys: []string{"unknown-flag-1", "unknown-flag-2", "unknown-flag-3"},
			bodyFile: testdataDir + ofrepValidRequestJSON,
			want:     metricHeader + metricName + "{flag_name=\"FLAG_NOT_FOUND\"} 3\n",
		},
		{
			name:     "should not count a request that is not evaluated",
			flagKeys: []string{numberFlag, unknownFlag},
			bodyFile: testdataDir + ofrepInvalidContextJSON,
			want:     "",
		},
		{
			name:      "should not count a request that ended",
			flagKeys:  []string{numberFlag, unknownFlag},
			bodyFile:  testdataDir + ofrepValidRequestJSON,
			cancelled: true,
			want:      "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reqCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			cfg := relaymock.FileConfig(configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, metrics, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

			bodyReqContent, err := os.ReadFile(tt.bodyFile)
			require.NoError(t, err, "request body file missing %s", tt.bodyFile)

			for _, flagKey := range tt.flagKeys {
				req := httptest.NewRequestWithContext(reqCtx,
					http.MethodPost, ofrepEvaluatePrefix+flagKey, strings.NewReader(string(bodyReqContent)))
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
				mux.ServeHTTP(httptest.NewRecorder(), req)
			}

			assert.NoError(t, testutil.GatherAndCompare(metrics.Registry, strings.NewReader(tt.want), metricName))
		})
	}
}

func Test_Evaluate_CacheableMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		opts          []ofrep.Option
		wantSemaphore bool
	}{
		{name: "both keys by default", wantSemaphore: true},
		{
			name:          "legacy only: option off",
			opts:          []ofrep.Option{ofrep.WithLegacyMetadataOnly(false)},
			wantSemaphore: true,
		},
		{name: "legacy only: option on", opts: []ofrep.Option{ofrep.WithLegacyMetadataOnly(true)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.FileConfig(configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{}, tt.opts...)
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

			body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
			require.NoError(t, err)

			req := httptest.NewRequestWithContext(t.Context(),
				http.MethodPost,
				"/ofrep/v1/evaluate/flags/number-flag",
				strings.NewReader(string(body)),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)

			var resp evaluateResponse
			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &resp, jsonkit.Lenient()))
			assert.Equal(t, true, resp.Metadata[ofrep.LegacyMetadataCacheable], "the legacy key is always sent")
			assert.Equal(t, true, resp.Metadata["gofeatureflag_cacheable"])

			if tt.wantSemaphore {
				assert.Equal(t, true, resp.Metadata[ofrep.MetadataCacheable])
				assert.Equal(t, true, resp.Metadata["semaphore_cacheable"])
			} else {
				assert.NotContains(t, resp.Metadata, ofrep.MetadataCacheable)
			}

			// number-flag has rules and none matches: the key of the default rule is a Semaphore key like the other
			assert.Equal(t, tt.wantSemaphore, resp.Metadata[ofrep.MetadataDefaultRule] != nil)
		})
	}
}

func Test_Evaluate_DisabledFlagOmitsValue(t *testing.T) {
	t.Parallel()

	const disableFlagKey = "disable-flag"

	t.Run("single flag disabled omits value while falsy active flag keeps value", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			wantValue  any
			name       string
			flagKey    string
			wantReason string
			wantHasVal bool
		}{
			{
				name:       "disabled flag omits value",
				flagKey:    disableFlagKey,
				wantReason: "DISABLED",
				wantHasVal: false,
			},
			{
				name:       "falsy non-disabled flag preserves value",
				flagKey:    targetingKeyRule,
				wantReason: flagdef.ReasonTargetingMatch,
				wantHasVal: true,
				wantValue:  false,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				cfg := relaymock.FileConfig(configFlagsLocation)
				flagsetManager := relaymock.NewDefault(t, &cfg)

				defer flagsetManager.Close()

				ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
				mux := http.NewServeMux()
				mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

				body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
				require.NoError(t, err)

				req := httptest.NewRequestWithContext(
					t.Context(),
					http.MethodPost,
					ofrepEvaluatePrefix+tt.flagKey,
					strings.NewReader(string(body)),
				)
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)

				require.Equal(t, http.StatusOK, rec.Code)

				var parsed map[string]any
				require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &parsed, jsonkit.Lenient()))
				assert.Equal(t, tt.flagKey, parsed["key"])
				assert.Equal(t, tt.wantReason, parsed["reason"])

				val, hasValue := parsed["value"]
				assert.Equal(t, tt.wantHasVal, hasValue, "body: %s", rec.Body.String())

				if tt.wantHasVal {
					assert.Equal(t, tt.wantValue, val)
				}
			})
		}
	})

	t.Run("bulk evaluation omits value for disabled flag", func(t *testing.T) {
		t.Parallel()

		cfg := relaymock.FileConfig(configFlagsLocation)
		flagsetManager := relaymock.NewDefault(t, &cfg)

		defer flagsetManager.Close()

		ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})

		body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
		require.NoError(t, err)

		req := httptest.NewRequestWithContext(
			t.Context(),
			http.MethodPost,
			fixtures.OFREPEvaluateFlagsPath,
			strings.NewReader(string(body)),
		)
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		require.NoError(t, ctrl.BulkEvaluate(rec, req))
		require.Equal(t, http.StatusOK, rec.Code)

		var payload struct {
			Flags []map[string]any `json:"flags"`
		}
		require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &payload, jsonkit.Lenient()))

		var disabledEntry map[string]any

		for _, entry := range payload.Flags {
			if entry["key"] == disableFlagKey {
				disabledEntry = entry

				break
			}
		}

		require.NotNil(t, disabledEntry)
		assert.Equal(t, "DISABLED", disabledEntry["reason"])
		assert.NotContains(t, disabledEntry, "value")
		// the single evaluation of a disabled flag answers SdkDefault: the bulk item says the same
		assert.Equal(t, flagdef.VariationSDKDefault, disabledEntry["variant"])
	})
}

func Test_Evaluate_OFREPReasonMapping(t *testing.T) {
	t.Parallel()

	validReq, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
	require.NoError(t, err)

	targetingKeyReq, err := os.ReadFile(testdataDir + "/ofrep/valid_targeting_key_query_request.json")
	require.NoError(t, err)

	tests := []struct {
		name       string
		flagKey    string
		reqBody    string
		wantReason string
	}{
		{
			name:       "default rule maps DEFAULT to TARGETING_MATCH",
			flagKey:    numberFlag,
			reqBody:    string(validReq),
			wantReason: flagdef.ReasonTargetingMatch,
		},
		{
			name:       "targeting rule split maps TARGETING_MATCH_SPLIT to SPLIT",
			flagKey:    "array-flag",
			reqBody:    `{"context":{"targetingKey":"user-1","anonymous":true}}`,
			wantReason: flagdef.ReasonSplit,
		},
		{
			name:       "percentage default rule keeps SPLIT",
			flagKey:    "new-admin-access",
			reqBody:    string(validReq),
			wantReason: flagdef.ReasonSplit,
		},
		{
			name:       "targeting match keeps TARGETING_MATCH",
			flagKey:    targetingKeyRule,
			reqBody:    string(targetingKeyReq),
			wantReason: flagdef.ReasonTargetingMatch,
		},
		{
			name:       "disabled flag keeps DISABLED",
			flagKey:    "disable-flag",
			reqBody:    string(validReq),
			wantReason: flagdef.ReasonDisabled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.FileConfig(configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				ofrepEvaluatePrefix+tt.flagKey,
				strings.NewReader(tt.reqBody),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code)

			var single evaluateResponse
			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &single, jsonkit.Lenient()))
			assert.Equal(t, tt.wantReason, single.Reason, "single evaluation reason")

			bulkReq := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				fixtures.OFREPEvaluateFlagsPath,
				strings.NewReader(tt.reqBody),
			)
			bulkReq.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			bulkRec := httptest.NewRecorder()
			require.NoError(t, ctrl.BulkEvaluate(bulkRec, bulkReq))
			require.Equal(t, http.StatusOK, bulkRec.Code)

			var bulk model.OFREPBulkEvaluateSuccessResponse
			require.NoError(t, jsonv2.Unmarshal(bulkRec.Body.Bytes(), &bulk, jsonkit.Lenient()))

			var foundReason string

			for _, flag := range bulk.Flags {
				if flag.Key == tt.flagKey {
					foundReason = flag.Reason

					break
				}
			}

			assert.Equal(t, tt.wantReason, foundReason, "bulk evaluation reason")
		})
	}
}

func mustEventStream(t *testing.T, baseURL string, delay int) ofrep.EventStream {
	t.Helper()

	stream, err := ofrep.NewEventStream(baseURL, delay)
	require.NoError(t, err)

	return stream
}

func Test_BulkEvaluate_AllFlagMetric(t *testing.T) {
	t.Parallel()

	const (
		metricName   = "semaphore_all_flag_evaluations_total"
		metricHeader = "# HELP " + metricName + " Counter events for number of all flags requests.\n" +
			"# TYPE " + metricName + " counter\n"
	)

	tests := []struct {
		name      string
		want      string
		cancelled bool
	}{
		{name: "a bulk request is counted", want: metricHeader + metricName + " 1\n"},
		{name: "a bulk request that ended is not counted", cancelled: true, want: metricHeader + metricName + " 0\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reqCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			cfg := relaymock.FileConfig(configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, metrics, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

			body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
			require.NoError(t, err)

			req := httptest.NewRequestWithContext(reqCtx,
				http.MethodPost, "/ofrep/v1/evaluate/flags", strings.NewReader(string(body)))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			mux.ServeHTTP(httptest.NewRecorder(), req)

			assert.NoError(t, testutil.GatherAndCompare(metrics.Registry, strings.NewReader(tt.want), metricName))
		})
	}
}

const (
	ofrepBulkPath         = "/ofrep/v1/evaluate/flags"
	errInvalidContextCode = "INVALID_CONTEXT"
	tooLargeText          = "too large"
	setKey                = "set-key"
)

// unknownLengthReader hides the length of the body, like a chunked request does.
type unknownLengthReader struct{ io.Reader }

func TestEvaluate_BodyLimit(t *testing.T) {
	t.Parallel()

	big := `{"context":{"targetingKey":"u","padding":"` + strings.Repeat(
		"a",
		int(helper.DefaultEvaluationMaxBodyBytes),
	) + `"}}`
	small := `{"context":{"targetingKey":"u"}}`

	tests := []struct {
		body            io.Reader
		name            string
		path            string
		wantErrorCode   string
		wantErrContains string
		contentLength   int64
		wantStatus      int
		protoMajor      int
		wantClose       bool
	}{
		{
			name:            "single, known length over the limit",
			path:            ofrepEvaluatePrefix + targetingKeyRule,
			body:            strings.NewReader(big),
			contentLength:   int64(len(big)),
			protoMajor:      1,
			wantClose:       true,
			wantStatus:      http.StatusBadRequest,
			wantErrorCode:   errInvalidContextCode,
			wantErrContains: tooLargeText,
		},
		{
			name:            "single, unknown length over the limit",
			path:            ofrepEvaluatePrefix + targetingKeyRule,
			body:            unknownLengthReader{strings.NewReader(big)},
			contentLength:   -1,
			wantStatus:      http.StatusBadRequest,
			wantErrorCode:   errInvalidContextCode,
			wantErrContains: tooLargeText,
		},
		{
			// "Connection" is not sent on HTTP/2: it would close the connection of the other requests it carries
			name:            "single, known length over the limit on HTTP/2",
			path:            ofrepEvaluatePrefix + targetingKeyRule,
			body:            strings.NewReader(big),
			contentLength:   int64(len(big)),
			protoMajor:      2,
			wantStatus:      http.StatusBadRequest,
			wantErrorCode:   errInvalidContextCode,
			wantErrContains: tooLargeText,
		},
		{name: "single, unknown length under the limit", path: ofrepEvaluatePrefix + targetingKeyRule,
			body: unknownLengthReader{strings.NewReader(small)}, contentLength: -1, wantStatus: http.StatusOK},
		{
			name:            "bulk, known length over the limit",
			path:            ofrepBulkPath,
			body:            strings.NewReader(big),
			contentLength:   int64(len(big)),
			protoMajor:      1,
			wantClose:       true,
			wantStatus:      http.StatusBadRequest,
			wantErrorCode:   errInvalidContextCode,
			wantErrContains: tooLargeText,
		},
		{
			name:            "bulk, unknown length over the limit",
			path:            ofrepBulkPath,
			body:            unknownLengthReader{strings.NewReader(big)},
			contentLength:   -1,
			wantStatus:      http.StatusBadRequest,
			wantErrorCode:   errInvalidContextCode,
			wantErrContains: tooLargeText,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.FileConfig(configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
			mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path, tt.body)
			req.ContentLength = tt.contentLength

			if tt.protoMajor != 0 {
				req.ProtoMajor = tt.protoMajor
			}

			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code, rec.Body.String())
			assert.Equal(t, tt.wantClose, rec.Header().Get("Connection") == "close",
				"a body refused unread ends the connection with the answer (HTTP/1 only)")

			if tt.wantErrorCode != "" {
				assert.Contains(t, rec.Body.String(), tt.wantErrorCode)
				assert.Contains(t, rec.Body.String(), tt.wantErrContains)
			}
		})
	}
}

// A body over the limit is refused with the same status and the same text whether its length is declared or not.
func TestEvaluate_BodyLimitIsTheSameForEveryLength(t *testing.T) {
	t.Parallel()

	big := `{"context":{"targetingKey":"u","padding":"` + strings.Repeat(
		"a",
		int(helper.DefaultEvaluationMaxBodyBytes),
	) + `"}}`

	for _, tt := range []struct {
		name string
		path string
	}{
		{name: "single", path: ofrepEvaluatePrefix + targetingKeyRule},
		{name: "bulk", path: ofrepBulkPath},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.FileConfig(configFlagsLocation)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			defer flagsetManager.Close()

			ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
			mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

			send := func(body io.Reader, length int64) *httptest.ResponseRecorder {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path, body)
				req.ContentLength = length
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)

				return rec
			}

			fixed := send(strings.NewReader(big), int64(len(big)))
			chunked := send(unknownLengthReader{strings.NewReader(big)}, -1)

			assert.Equal(t, http.StatusBadRequest, fixed.Code)
			assert.Equal(t, fixed.Code, chunked.Code)
			assert.Equal(t, fixed.Body.String(), chunked.Body.String())
		})
	}
}

func TestEvaluate_FlagSetFailureStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		path       string
		apiKey     string
		wantStatus int
	}{
		{name: "single, admin key", path: ofrepEvaluatePrefix + targetingKeyRule, apiKey: adminAPIKey,
			wantStatus: http.StatusForbidden},
		{name: "bulk, admin key", path: ofrepBulkPath, apiKey: adminAPIKey, wantStatus: http.StatusForbidden},
		{name: "single, unknown key", path: ofrepEvaluatePrefix + targetingKeyRule, apiKey: unknownAPIKey,
			wantStatus: http.StatusBadRequest},
		{name: "bulk, unknown key", path: ofrepBulkPath, apiKey: unknownAPIKey, wantStatus: http.StatusBadRequest},
		{name: "single, no key", path: ofrepEvaluatePrefix + targetingKeyRule, apiKey: "",
			wantStatus: http.StatusBadRequest},
		{name: "single, flag set key", path: ofrepEvaluatePrefix + targetingKeyRule, apiKey: setKey,
			wantStatus: http.StatusOK},
		{name: "bulk, flag set key", path: ofrepBulkPath, apiKey: setKey, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			manager := relaymock.NewNamed(t, relaymock.Named{
				Name: "set", APIKeys: []string{setKey}, Config: relaymock.FileConfig(configFlagsLocation),
			}).WithAdminKeys(adminAPIKey)

			defer manager.Close()

			ctrl := ofrep.NewOFREPEvaluate(manager, &metric.Metrics{}, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
			mux.Handle("POST "+ofrepBulkPath, helper.Handle(ctrl.BulkEvaluate, false))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path,
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			if tt.apiKey != "" {
				req.Header.Set(helper.XAPIKeyHeader, tt.apiKey)
			}

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code, rec.Body.String())
		})
	}
}

const (
	metaOwner             = "owner"
	metaCacheable         = "semaphore_cacheable"
	metaLegacyCacheable   = "gofeatureflag_cacheable"
	metadataFlagsLocation = testdataDir + "/ofrep/metadata_flags.yaml"
	raceWorkers           = 8
	raceRounds            = 100
)

// A parsed OFREP success response, reduced to what the tests compare.
type evaluateResponse struct {
	Value    any            `json:"value"`
	Metadata map[string]any `json:"metadata"`
	Reason   string         `json:"reason"`
}

// requireRaceRunsClean checks that every worker ran every round, without an error, and that every evaluation was
// answered with a 200.
func requireRaceRunsClean(t *testing.T, evalResults [][]int, evalErrs, pollErrs [][]error) {
	t.Helper()

	for worker := range raceWorkers {
		require.Len(t, evalResults[worker], raceRounds)
		require.Len(t, pollErrs[worker], raceRounds)

		for round := range raceRounds {
			require.NoError(t, evalErrs[worker][round])
			require.NoError(t, pollErrs[worker][round])
			require.Equal(t, http.StatusOK, evalResults[worker][round])
		}
	}
}

func TestEvaluate_DoesNotWriteIntoTheCachedFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantValue    any
		wantMetadata map[string]any
		// wantCachedMetadata is the metadata of the flag as the configuration endpoint serves it, with no
		// cacheable key: the evaluations must leave the cached flag as it was loaded.
		wantCachedMetadata map[string]any
		name               string
		flagKey            string
		wantReason         string
	}{
		{
			name:       "disabled flag with metadata",
			flagKey:    "disabled-with-metadata",
			wantValue:  nil,
			wantReason: "DISABLED",
			// the document types the entries of the metadata as booleans, strings and numbers: the object is not sent
			wantMetadata: map[string]any{
				metaOwner:           "team-a",
				metaCacheable:       true,
				metaLegacyCacheable: true,
			},
			wantCachedMetadata: map[string]any{
				metaOwner: "team-a",
				"links":   map[string]any{"docs": "https://example.com/docs"},
			},
		},
		{
			name:       "enabled flag with metadata",
			flagKey:    "enabled-with-metadata",
			wantValue:  "on",
			wantReason: "STATIC",
			wantMetadata: map[string]any{
				metaOwner:           "team-b",
				metaCacheable:       true,
				metaLegacyCacheable: true,
			},
			wantCachedMetadata: map[string]any{metaOwner: "team-b"},
		},
		{
			name:       "default rule of a flag with metadata and rules",
			flagKey:    "rules-with-metadata",
			wantValue:  "fallback",
			wantReason: flagdef.ReasonTargetingMatch,
			wantMetadata: map[string]any{
				metaOwner:                 "team-c",
				metaCacheable:             true,
				metaLegacyCacheable:       true,
				ofrep.MetadataDefaultRule: true,
			},
			wantCachedMetadata: map[string]any{metaOwner: "team-c"},
		},
		{
			name:    "flag without metadata",
			flagKey: "object-flag",
			wantValue: map[string]any{
				"theme":  "light",
				"limits": map[string]any{"max": float64(3)},
				"tags":   []any{"a", "b"},
			},
			wantReason: "STATIC",
			wantMetadata: map[string]any{
				metaCacheable:       true,
				metaLegacyCacheable: true,
			},
			wantCachedMetadata: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.FileConfig(metadataFlagsLocation)
			cfg.FileFormat = protocol.FormatYAML
			flagsetManager := relaymock.NewDefault(t, &cfg)

			evalCtrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
			configCtrl := semaphore.NewAPIFlagConfiguration(flagsetManager, &metric.Metrics{})

			body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
			require.NoError(t, err)

			evaluate := func() (*httptest.ResponseRecorder, error) {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, ofrepEvaluatePrefix+tt.flagKey,
					strings.NewReader(string(body)))
				req.SetPathValue("flagKey", tt.flagKey)
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

				rec := httptest.NewRecorder()

				return rec, evalCtrl.Evaluate(rec, req)
			}

			// the evaluations and the configuration polls start together and overlap: with the flag's own map
			// handed out, the race detector reports the write, or the runtime stops on the concurrent iteration.
			start := make(chan struct{})
			evalResults := make([][]int, raceWorkers)
			evalErrs := make([][]error, raceWorkers)
			pollErrs := make([][]error, raceWorkers)

			var wg sync.WaitGroup

			for worker := range raceWorkers {
				wg.Go(func() {
					<-start

					for range raceRounds {
						rec, evalErr := evaluate()
						evalErrs[worker] = append(evalErrs[worker], evalErr)
						evalResults[worker] = append(evalResults[worker], rec.Code)
					}
				})
				wg.Go(func() {
					<-start

					for range raceRounds {
						_, pollErr := configCtrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
							Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
							RawBody: []byte(`{}`),
						})
						pollErrs[worker] = append(pollErrs[worker], pollErr)
					}
				})
			}

			close(start)
			wg.Wait()

			requireRaceRunsClean(t, evalResults, evalErrs, pollErrs)

			// the provider-facing response is unchanged: the cacheable keys are in the metadata.
			rec, err := evaluate()
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, rec.Code)

			var got evaluateResponse
			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &got, jsonkit.Lenient()))
			assert.Equal(t, tt.wantValue, got.Value)
			assert.Equal(t, tt.wantReason, got.Reason)
			assert.Equal(t, tt.wantMetadata, got.Metadata)

			// and the cached flag is as it was loaded: the configuration endpoint serves no cacheable key.
			out, err := configCtrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
				RawBody: []byte(`{}`),
			})
			require.NoError(t, err)
			require.Contains(t, out.Body.Flags, tt.flagKey)
			assert.Equal(t, tt.wantCachedMetadata, out.Body.Flags[tt.flagKey].GetMetadata())
		})
	}
}

const (
	arrayFlag    = "array-flag"
	arrayVariant = "Default"
	splicedValue = `["spliced"]`
	ofrepContext = `{"context":{"targetingKey":"u"}}`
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

func TestEncodedValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		flag       string
		wantBody   string
		wantAbsent string
		bulk       bool
	}{
		{name: "single takes the stored bytes", flag: arrayFlag, wantBody: `"value":` + splicedValue},
		{name: "single of a flag with none stored encodes the value", flag: numberFlag, wantBody: `"value":`,
			wantAbsent: splicedValue},
		{name: "bulk takes the stored bytes of the flag that has them", bulk: true,
			wantBody: `{"key":"array-flag","value":` + splicedValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.FileConfig(configFlagsLocation)
			set, err := relaymock.NewDefault(t, &cfg).FlagSet("")
			require.NoError(t, err)

			stored, err := flagstate.EncodeValue([]any{"spliced"})
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(&relaymock.Resolver{Set: encodedSet{FlagSet: set, stored: stored}},
				&metric.Metrics{}, ofrep.EventStream{})

			path := ofrepEvaluatePrefix + tt.flag
			if tt.bulk {
				path = "/ofrep/v1/evaluate/flags"
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(ofrepContext))
			req.SetPathValue("flagKey", tt.flag)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()

			if tt.bulk {
				require.NoError(t, ctrl.BulkEvaluate(rec, req))
			} else {
				require.NoError(t, ctrl.Evaluate(rec, req))
			}

			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantBody)

			if tt.wantAbsent != "" {
				assert.NotContains(t, rec.Body.String(), tt.wantAbsent)
			}
		})
	}
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (e encodedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Values: e}
}
