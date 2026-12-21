package httpstore_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/connreuse"
)

// With one connection at most, two reads that the server refuses share one connection: the body of the answer is read
// before the close.
func TestHTTPStore_RefusedAnswerKeepsTheConnection(t *testing.T) {
	t.Parallel()

	for _, status := range []int{http.StatusInternalServerError, http.StatusNotFound, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()

			target, accepted := connreuse.Server(t, status, connreuse.Body(48<<10))

			store, err := httpstore.New(
				&httpstore.Config{
					BaseURL: target,
					Client:  map[string]any{"MaxConnsPerHost": 1},
					Tracing: tracing.Providers{
						TracerProvider: nil,
						MeterProvider:  nil,
						Propagator:     nil,
					},
					DialContext:      nil,
					RoundTripper:     nil,
					Headers:          nil,
					Authorize:        nil,
					Reject:           nil,
					Now:              nil,
					ListingBody:      nil,
					Accept:           "",
					Query:            "",
					DirectoryMedia:   "",
					RemainingHeaders: nil,
					KeySuffix:        "",
					RateLimitPrefix:  "",
					CABundlePEM:      nil,
					ConnectTimeout:   0,
					HeaderTimeout:    0,
					RequestTimeout:   0,
					MaxRetryAfter:    0,
					MaxRedirects:     0,
					MinTLSVersion:    0,
					AllowCleartext:   false,
					RateLimitHeaders: false,
					KeyAsSegment:     false,
				},
			)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			for range 2 {
				_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "a", Limit: httpLimit})
				require.Error(t, err)
			}

			assert.Equal(t, int64(1), accepted())
		})
	}
}
