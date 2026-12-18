package httpsink_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

const limit = 1 << 20

func TestSink_Body(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		size         int
		wantStatus   int
		wantRequests int
		wantFailures int
	}{
		{name: "at the limit is recorded", size: limit, wantStatus: http.StatusOK, wantRequests: 1},
		{name: "over the limit is refused, not recorded empty", size: limit + 1,
			wantStatus: http.StatusRequestEntityTooLarge, wantFailures: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := httpsink.New(t, http.StatusOK)

			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, sink.URL,
				bytes.NewReader(bytes.Repeat([]byte("a"), tt.size)))
			require.NoError(t, err)

			resp, err := httpclient.DefaultHTTPClient().Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.Len(t, sink.Requests(), tt.wantRequests)
			assert.Len(t, sink.Failures(), tt.wantFailures)
		})
	}
}
