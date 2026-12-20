package semaphore_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func Test_health_Handler(t *testing.T) {
	t.Parallel()

	type want struct {
		bodyFile   string
		httpCode   int
		handlerErr bool
	}

	tests := []struct {
		srv      *relaymock.MockMonitoringService
		name     string
		want     want
		wantInit bool
	}{
		{
			name: "valid health",
			srv:  &relaymock.MockMonitoringService{HealthResponse: model.HealthResponse{Initialized: true}},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/health/valid.json",
			},
			wantInit: true,
		},
		{
			name: "nil monitoring service does not panic",
			want: want{httpCode: http.StatusOK},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var healthCtrl *semaphore.Health
			if tt.srv != nil {
				healthCtrl = semaphore.NewHealth(tt.srv)
			} else {
				healthCtrl = semaphore.NewHealth(nil)
			}

			out, res := healthCtrl.Handle(t.Context(), &struct{}{})

			if tt.want.handlerErr {
				assert.Error(t, res, handlerShouldReturnAn)

				return
			}

			require.NoError(t, res)
			assert.Equal(t, tt.wantInit, out.Body.Initialized)

			if tt.want.bodyFile == "" {
				return
			}

			body, err := os.ReadFile(tt.want.bodyFile)
			require.NoError(t, err, "Impossible the expected body file %s", tt.want.bodyFile)
			got, err := jsonv2.Marshal(out.Body, jsonkit.Wire())
			require.NoError(t, err)
			assert.JSONEq(t, string(body), string(got), "Invalid response body")
		})
	}
}
