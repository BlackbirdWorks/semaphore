package gcsstore_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

// gcsFixtureOf serves a store with the prefix (empty: none) on the fake of the JSON API.
func gcsFixtureOf(prefix string) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := cloudfake.NewGCS(prefix)
		srv := httptest.NewServer(backend)

		store, err := gcsstore.New(t.Context(), &gcsstore.Config{
			Bucket: gcsBucket, Prefix: prefix, Endpoint: backend.Endpoint(srv.URL),
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			require.NoError(t, store.Close())
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: storetest.CloudWaivers()}
	}
}
