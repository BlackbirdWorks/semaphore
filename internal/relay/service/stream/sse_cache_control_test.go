package stream_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

func TestSSEService_CacheControlPreservation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		preset     string
		wantHeader string
	}{
		{name: "unset sets no-cache", preset: "", wantHeader: "no-cache"},
		{name: "preserves private, no-store", preset: "private, no-store", wantHeader: "private, no-store, no-cache"},
		{name: "does not duplicate no-cache", preset: "private, no-cache", wantHeader: "private, no-cache"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			broker := stream.NewSSEBroker()
			defer func() { assert.NoError(t, broker.Close(t.Context())) }()

			subscribed := make(chan struct{}, 1)

			broker.SetOnSubscribe(func(string) {
				select {
				case subscribed <- struct{}{}:
				default:
				}
			})

			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.preset != "" {
					w.Header().Set("Cache-Control", tt.preset)
				}

				broker.ServeHTTP(w, r)
			})

			srv := httptest.NewServer(handler)
			defer srv.Close()

			ctx := t.Context()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+streamFlagsetA, http.NoBody)
			require.NoError(t, err)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			defer func() { assert.NoError(t, resp.Body.Close()) }()

			assert.Equal(t, tt.wantHeader, resp.Header.Get("Cache-Control"))
		})
	}
}
