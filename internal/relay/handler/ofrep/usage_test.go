package ofrep_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// An answer that holds a flag counts it as used, once; the flag set decides which names are flags. A bulk answer counts
// the flags of its list, or every flag when it has none. A request that ended counts nothing.
func Test_Evaluate_CountsUsage(t *testing.T) {
	t.Parallel()

	bulkList := `{"context":{"targetingKey":"u","semaphore":{"flagList":["number-flag","other-flag"]}}}`

	tests := []struct {
		name      string
		path      string
		body      string
		wantUsage []string
		cancelled bool
	}{
		{
			name:      "a single evaluation of a held flag",
			path:      ofrepEvaluatePrefix + numberFlag,
			wantUsage: []string{numberFlag},
		},
		{name: "a single evaluation of a flag that is not held", path: ofrepEvaluatePrefix + targetingKeyRule},
		{name: "a single evaluation of a flag that does not exist", path: ofrepEvaluatePrefix + unknownFlag},
		{name: "a single evaluation of a request that ended", path: ofrepEvaluatePrefix + numberFlag, cancelled: true},
		{name: "a bulk answer of every flag", path: bulkPath, wantUsage: []string{mock.UsageAll}},
		{
			name:      "a bulk answer of a list",
			path:      bulkPath,
			body:      bulkList,
			wantUsage: []string{numberFlag, "other-flag"},
		},
		{name: "a bulk request that ended", path: bulkPath, cancelled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := mock.NewCountedSets(t, configFlagsLocation, numberFlag)
			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(sets, metrics, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
			mux.Handle("POST "+bulkPath, helper.Handle(ctrl.BulkEvaluate, false))

			body := tt.body
			if body == "" {
				raw, readErr := os.ReadFile(testdataDir + ofrepValidRequestJSON)
				require.NoError(t, readErr)

				body = string(raw)
			}

			ctx := t.Context()

			if tt.cancelled {
				var cancel context.CancelFunc

				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			req := httptest.NewRequestWithContext(ctx, http.MethodPost, tt.path, strings.NewReader(body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			mux.ServeHTTP(httptest.NewRecorder(), req)

			assert.Equal(t, tt.wantUsage, served().Usage())
		})
	}
}
