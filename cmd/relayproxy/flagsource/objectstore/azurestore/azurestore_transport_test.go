package azurestore_test

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

// closeFailureBound is how long a failing run waits for a connection that Close left open; a passing run does not wait.
const closeFailureBound = 30 * time.Second

// TestAzureBlobStore_ParallelGets: the answer a call reads is the answer of its own request.
func TestAzureBlobStore_ParallelGets(t *testing.T) {
	t.Parallel()

	store := azStoreOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "busy") {
			w.Header().Set("X-Ms-Error-Code", "ServerBusy")
			w.Header().Set(hdrRetryAfter, "7")
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		w.Header().Set("ETag", tagOne)
		_, _ = w.Write([]byte("ok"))
	}))

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		fail []string
	)

	for i := range 64 {
		wg.Go(func() {
			key := "good"
			if i%2 == 0 {
				key = "busy"
			}

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 10})
			fetchErr, isFetch := errors.AsType[*objectstore.FetchError](err)

			good := key == "good" && err == nil && string(obj.Bytes) == "ok"
			busy := key == "busy" && isFetch && fetchErr.Throttled && fetchErr.RetryAfter == 7*time.Second

			if !good && !busy {
				mu.Lock()

				fail = append(fail, fmt.Sprintf("%s: %v", key, err))
				mu.Unlock()
			}
		})
	}

	wg.Wait()

	assert.Empty(t, fail)
}
