package bitbucketretriever_test

import (
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever/bitbucketretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

func newBitbucket() *http.Client {
	network := memhttp.New()
	network.Handle("api.bitbucket.org", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Ratelimit-Limit", "100")

		_, err := w.Write([]byte("flag: {}\n"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
	}))

	return &http.Client{Transport: network}
}

// The retriever reads its settings and never writes them: the default base URL is not stored in BaseURL, and calls at
// the same time share the rate limit state without a race (under -race it fails without a lock).
func TestRetriever_ConcurrentRetrieveKeepsTheSettings(t *testing.T) {
	t.Parallel()

	r := &bitbucketretriever.Retriever{RepositorySlug: "ws/other", FilePath: "conf/flags.yaml"}
	r.SetHTTPClient(newBitbucket())

	var wg sync.WaitGroup

	errs := make(chan error, 8)

	for range 8 {
		wg.Go(func() {
			_, err := r.Retrieve(t.Context())
			errs <- err
		})
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	assert.Empty(t, r.BaseURL, "the default is applied to the request, not stored in the settings")
}
