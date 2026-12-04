package storekit_test

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const (
	gcsBucket      = cloudfake.GCSBucket
	azAccount      = cloudfake.AzureAccount
	azContainer    = cloudfake.AzureContainer
	nameGCS        = "gcs"
	nameAzure      = "azure"
	keyYAML        = "m.yaml"
	keyUnclean     = "a//b"
	bodyABC        = "abc"
	loopback       = "http://127.0.0.1:1/"
	hdrContentType = "Content-Type"
)

func azKey() string { return cloudfake.AzureKey() }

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
			require.NoError(t, store.Close(context.Background()))
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: storetest.CloudWaivers()}
	}
}

// azFixtureOf serves a store with the prefix (empty: none) on the fake of the Blob service.
func azFixtureOf(prefix string) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := cloudfake.NewAzure(prefix)
		srv := httptest.NewServer(backend)

		store, err := azurestore.New(&azurestore.Config{
			AccountName: azAccount, Container: azContainer, Prefix: prefix, Endpoint: backend.Endpoint(srv.URL),
			AccountKey: storekit.NewSecret(azKey()),
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			store.CloseIdleConnections()
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: storetest.CloudWaivers()}
	}
}

// The keys the tests of the cloud stores use.
const (
	keyBackslash    = "a\\b"
	keyParentInside = "a/../b"
)
