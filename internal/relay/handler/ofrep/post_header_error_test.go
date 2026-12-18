package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// A body write that fails after the status was sent (a write deadline, a broken pipe) ends the response: the handler
// never writes a second status behind the first.
func TestEvaluateCtrl_WriteFailureAfterTheHeader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handle func(t *testing.T) func(http.ResponseWriter, *http.Request) error
		name   string
	}{
		{
			name: "single evaluation",
			handle: func(*testing.T) func(http.ResponseWriter, *http.Request) error {
				set := &usageMetadataFlagSet{
					metadataFlagSet: &metadataFlagSet{
						result: goldenResult(flagdef.ReasonStatic, func(r *model.RawVarResult) {
							r.VariationType, r.Value, r.Cacheable = "on", true, true
						}),
					},
					usage: &usageRecorder{},
				}
				resolver := &mock.Resolver{Keyed: map[string]mock.KeyedAnswer{"": {Set: set}, goldenKey: {Set: set}}}
				ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

				return ctrl.Evaluate
			},
		},
		{
			name: "bulk evaluation with a tag",
			handle: func(t *testing.T) func(http.ResponseWriter, *http.Request) error {
				t.Helper()

				return newRelay(t, relayConfig{}).ctrl.BulkEvaluate
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				"/ofrep/v1/evaluate/flags/"+goldenFlagKey,
				strings.NewReader(goldenBody),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", goldenFlagKey)

			if strings.HasPrefix(tt.name, "bulk") {
				req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, bulkPath, strings.NewReader(vipBody))
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
				req.Header.Set("X-Api-Key", baseRequest().apiKey)
			}

			w := testhelpers.NewFailingWriter()
			helper.Handle(tt.handle(t), false).ServeHTTP(w, req)

			assert.Equal(t, []int{http.StatusOK}, w.Statuses, "one status was written")
			assert.Empty(t, w.Body.String(), "no error body behind the failed response")
		})
	}
}
