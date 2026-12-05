package semaphore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// An evaluation of a flag that the flag set holds counts it as used, once; a flag that is not one and a request that
// ended count nothing.
func Test_flag_eval_Handler_CountsUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		flagKey   string
		wantUsage []string
		cancelled bool
	}{
		{name: "a held flag", flagKey: flagOnlyForAdmin, wantUsage: []string{flagOnlyForAdmin}},
		{name: "a flag that is not held", flagKey: testFlagRuleApply},
		{name: "a request that ended", flagKey: flagOnlyForAdmin, cancelled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := mock.NewCountedSets(t, configFlagsLocation, flagOnlyForAdmin)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			body, err := os.ReadFile(testdataDir + flagEvalValidRequest)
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
			_ = controller.NewFlagEval(sets, metrics).Handler(httptest.NewRecorder(), req)

			assert.Equal(t, tt.wantUsage, served().Usage())
		})
	}
}

// An all-flags answer counts the flags of its list as used, or every flag when it has no list.
func Test_all_flag_Handler_CountsUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
		wantUsage []string
	}{
		{name: "every flag", wantUsage: []string{mock.UsageAll}},
		{
			name:      "a list",
			body:      `{"evaluationContext":{"key":"u","custom":{"semaphore":{"flagList":["a-flag","b-flag"]}}}}`,
			wantUsage: []string{"a-flag", "b-flag"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := mock.NewCountedSets(t, configFlagsLocation, flagOnlyForAdmin)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			body := tt.body
			if body == "" {
				raw, readErr := os.ReadFile(testdataDir + "/all_flags/valid_request.json")
				require.NoError(t, readErr)

				body = string(raw)
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags", strings.NewReader(body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			require.NoError(t, controller.NewAllFlags(sets, metrics).Handler(httptest.NewRecorder(), req))

			assert.Equal(t, tt.wantUsage, served().Usage())
		})
	}
}
