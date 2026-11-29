package relaycore_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const cloudPrefix = "tenant/prod"

// The scenario on the fake of Google Cloud Storage, below a prefix, with no credentials (an emulator): a published
// change is served after one poll, and the relay keeps serving when the service goes away.
func TestE2E_GoogleStorageStore(t *testing.T) {
	t.Parallel()

	fake := cloudfake.NewGCS(cloudPrefix)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	runScenario(t, &storeFixture{
		put: func(key string, data []byte) { require.NoError(t, fake.Put(key, data)) }, down: fake.GoDown,
		doc: "version: 2\nconnections:\n  " + connName + ": {type: googleStorage, bucket: " + cloudfake.GCSBucket +
			", prefix: " + cloudPrefix + ", endpoint: \"" + fake.Endpoint(srv.URL) + "\"}\n" + controlDoc(connName, ""),
		env: map[string]string{},
	}, nil)
}

// The scenario on the fake of Azure Blob Storage, below a prefix, with the account key from the environment.
func TestE2E_AzureBlobStore(t *testing.T) {
	t.Parallel()

	fake := cloudfake.NewAzure(cloudPrefix)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	runScenario(t, &storeFixture{
		put:  func(key string, data []byte) { require.NoError(t, fake.Put(key, data)) },
		down: fake.GoDown,
		doc: "version: 2\nconnections:\n  " + connName + ": {type: azureBlobStorage, accountName: " + cloudfake.AzureAccount +
			", container: " + cloudfake.AzureContainer + ", prefix: " + cloudPrefix + ", endpoint: \"" + fake.Endpoint(
			srv.URL,
		) +
			"\", accountKey: {fromEnv: AZ_KEY}}\n" + controlDoc(
			connName,
			"",
		),
		env: map[string]string{"AZ_KEY": cloudfake.AzureKey()},
	}, nil)
}
