package gcsstore_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

// TestGCSStore_ParallelGets: many reads at once share one client, one transport and one token source; under -race no
// read sees another's state, and every read carries the token.
func TestGCSStore_ParallelGets(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/token") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"the-token","token_type":"Bearer","expires_in":3600}`))

			return
		}

		if r.Header.Get("Authorization") != "Bearer the-token" {
			w.WriteHeader(http.StatusForbidden)

			return
		}

		w.Header().Set(hdrGeneration, "3")
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	const readers = 64

	var wg sync.WaitGroup

	failures := make(chan error, readers)

	for range readers {
		wg.Go(func() {
			obj, getErr := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
			if getErr == nil && string(obj.Bytes) != "ok" {
				getErr = assert.AnError
			}

			failures <- getErr
		})
	}

	wg.Wait()
	close(failures)

	for getErr := range failures {
		require.NoError(t, getErr)
	}
}
