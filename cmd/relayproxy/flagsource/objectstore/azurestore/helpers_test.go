package azurestore_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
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
