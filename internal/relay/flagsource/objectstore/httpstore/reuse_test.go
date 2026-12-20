package httpstore_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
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
				&httpstore.Config{BaseURL: target, Client: map[string]any{"MaxConnsPerHost": 1}},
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
