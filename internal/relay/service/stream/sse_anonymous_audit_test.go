package stream_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

func TestSSEBroker_ServeAnonymous(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		stillValid bool
		wantStatus int
		wantConns  int
	}{
		{
			name:       "withdrawn before registration returns 401",
			stillValid: false,
			wantStatus: http.StatusUnauthorized,
			wantConns:  0,
		},
		{name: "valid anonymous stream connects", stillValid: true, wantStatus: http.StatusOK, wantConns: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewSSEBroker(stream.WithSSEHeartbeatInterval(0))

			t.Cleanup(func() {
				//nolint:errcheck // best-effort teardown of test SSE broker
				_ = svc.Close(context.Background())
			})

			ctx, cancel := context.WithCancel(t.Context())
			if tt.stillValid {
				cancel()
			} else {
				defer cancel()
			}

			target := "/?stream=" + setOne
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
			rec := httptest.NewRecorder()

			svc.ServeKeyed(rec, req, "", func() bool { return tt.stillValid })

			require.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantConns, svc.Connections())
		})
	}
}
