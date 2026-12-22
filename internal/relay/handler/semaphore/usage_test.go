package semaphore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// An evaluation of a flag that the flag set holds counts it as used, once; a flag that is not one and a request that
// ended count nothing.
func Test_flag_eval_Handler_CountsUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		flagKey   string
		bodyFile  string
		wantUsage []string
		cancelled bool
	}{
		{name: "a held flag", flagKey: flagOnlyForAdmin, wantUsage: []string{flagOnlyForAdmin}},
		{
			// the answer is an error reason (no targeting key): the flag is held, so it is counted, as a feature event
			// is made for it
			name: "a held flag that answers an error", flagKey: flagOnlyForAdmin,
			bodyFile: "/flag_eval/no_user_key_request.json", wantUsage: []string{flagOnlyForAdmin},
		},
		{name: "a flag that is not held", flagKey: testFlagRuleApply},
		{name: "a flag that the flag set does not know", flagKey: "random-key-does-not-exist"},
		{name: "a malformed body", flagKey: flagOnlyForAdmin, bodyFile: "/flag_eval/invalid_json_request.json"},
		{
			name: "a request that holds the retired user field", flagKey: flagOnlyForAdmin,
			bodyFile: "/flag_eval/legacy_user_request.json",
		},
		{name: "a request that ended", flagKey: flagOnlyForAdmin, cancelled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := relaymock.NewCountedSets(t, configFlagsLocation, flagOnlyForAdmin)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			bodyFile := flagEvalValidRequest
			if tt.bodyFile != "" {
				bodyFile = tt.bodyFile
			}

			body, err := os.ReadFile(testdataDir + bodyFile)
			require.NoError(t, err)

			ctx := t.Context()

			if tt.cancelled {
				var cancel context.CancelFunc

				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			req := httptest.NewRequestWithContext(ctx,
				http.MethodPost, "/v1/feature/"+tt.flagKey+"/eval", strings.NewReader(string(body)))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", tt.flagKey)
			//nolint:errcheck // error ignored; test checks side effects or faults
			_ = semaphore.NewFlagEval(sets, metrics).Handler(httptest.NewRecorder(), req)

			assert.Equal(t, tt.wantUsage, usageOf(served()))
		})
	}
}

// An all-flags answer counts the flags of its list as used, or every flag when it has no list.
func Test_all_flag_Handler_CountsUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
		bodyFile  string
		wantUsage []string
	}{
		{name: "every flag", wantUsage: []string{relaymock.UsageAll}},
		{name: "a malformed body", bodyFile: "/all_flags/invalid_json_request.json"},
		{name: "a request that holds the retired user field", bodyFile: "/all_flags/legacy_user_request.json"},
		{
			name:      "a list",
			body:      `{"evaluationContext":{"key":"u","custom":{"semaphore":{"flagList":["a-flag","b-flag"]}}}}`,
			wantUsage: []string{"a-flag", "b-flag"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := relaymock.NewCountedSets(t, configFlagsLocation, flagOnlyForAdmin)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			body := tt.body
			if body == "" {
				bodyFile := "/all_flags/valid_request.json"
				if tt.bodyFile != "" {
					bodyFile = tt.bodyFile
				}

				raw, readErr := os.ReadFile(testdataDir + bodyFile)
				require.NoError(t, readErr)

				body = string(raw)
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags", strings.NewReader(body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			//nolint:errcheck // error ignored; test checks side effects or faults
			_ = semaphore.NewAllFlags(sets, metrics).Handler(httptest.NewRecorder(), req)

			assert.Equal(t, tt.wantUsage, usageOf(served()))
		})
	}
}

// usageOf is what the answers counted as used; nothing when the request never reached its flag set.
func usageOf(served *relaymock.Counted) []string {
	if served == nil {
		return nil
	}

	return served.Usage()
}

// A request that the flag sets do not authenticate never reaches a flag set, so it counts nothing, on either route.
func Test_Handlers_CountNoUsageWithoutAFlagSet(t *testing.T) {
	t.Parallel()

	const flagSetKey = "set-key"

	tests := []struct {
		name   string
		path   string
		handle func(sets *relaymock.FlagSets, metrics *metric.Metrics) func(http.ResponseWriter, *http.Request) error
		apiKey string
	}{
		{
			name:   "single evaluation, unknown key",
			path:   "/v1/feature/" + flagOnlyForAdmin + "/eval",
			apiKey: unknownName,
			handle: func(sets *relaymock.FlagSets, metrics *metric.Metrics) func(http.ResponseWriter, *http.Request) error {
				return semaphore.NewFlagEval(sets, metrics).Handler
			},
		},
		{
			name: "single evaluation, no key",
			path: "/v1/feature/" + flagOnlyForAdmin + "/eval",
			handle: func(sets *relaymock.FlagSets, metrics *metric.Metrics) func(http.ResponseWriter, *http.Request) error {
				return semaphore.NewFlagEval(sets, metrics).Handler
			},
		},
		{
			name:   "all flags, unknown key",
			path:   "/v1/allflags",
			apiKey: unknownName,
			handle: func(sets *relaymock.FlagSets, metrics *metric.Metrics) func(http.ResponseWriter, *http.Request) error {
				return semaphore.NewAllFlags(sets, metrics).Handler
			},
		},
		{
			name: "all flags, no key",
			path: "/v1/allflags",
			handle: func(sets *relaymock.FlagSets, metrics *metric.Metrics) func(http.ResponseWriter, *http.Request) error {
				return semaphore.NewAllFlags(sets, metrics).Handler
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var served atomic.Int32

			sets := relaymock.NewNamed(t, relaymock.Named{
				Name: "set", APIKeys: []string{flagSetKey}, Config: relaymock.FileConfig(configFlagsLocation),
			}).WithWrap(func(engine relaymock.Engine) service.FlagSet {
				served.Add(1)

				return relaymock.NewCounted(engine, flagOnlyForAdmin)
			})

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			body, err := os.ReadFile(testdataDir + flagEvalValidRequest)
			require.NoError(t, err)

			req := httptest.NewRequestWithContext(
				t.Context(), http.MethodPost, tt.path, strings.NewReader(string(body)),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", flagOnlyForAdmin)

			if tt.apiKey != "" {
				req.Header.Set(protocol.HeaderAuthorization, "Bearer "+tt.apiKey)
			}

			require.Error(t, tt.handle(sets, metrics)(httptest.NewRecorder(), req))
			assert.Zero(t, served.Load(), "no flag set was served to the request")
		})
	}
}
