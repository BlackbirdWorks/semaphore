//go:build docker

package relaycore_test

import (
	"fmt"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/azure/azurite"
)

// The scenario on the Azurite emulator: the real Blob service protocol, with the shared key from the environment.
func TestE2E_AzureBlobStore_Azurite(t *testing.T) {
	t.Parallel()

	emulator, err := azurite.Run(t.Context(), "mcr.microsoft.com/azure-storage/azurite:3.35.0", testcontainers.WithCmd(
		"azurite", "--blobHost", "0.0.0.0", "--queueHost", "0.0.0.0", "--tableHost", "0.0.0.0", "--skipApiVersionCheck",
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(emulator)) })

	base, err := emulator.BlobServiceURL(t.Context())
	require.NoError(t, err)

	service := base + "/" + azurite.AccountName

	cred, err := azblob.NewSharedKeyCredential(azurite.AccountName, azurite.AccountKey)
	require.NoError(t, err)

	client, err := azblob.NewClientWithSharedKeyCredential(service, cred, nil)
	require.NoError(t, err)

	const container = "control"

	_, err = client.CreateContainer(t.Context(), container, nil)
	require.NoError(t, err)

	runScenario(t, &storeFixture{
		put: func(key string, data []byte) {
			_, putErr := client.UploadBuffer(t.Context(), container, key, data, nil)
			require.NoError(t, putErr)
		},
		down: func() {
			_, delErr := client.DeleteContainer(t.Context(), container, nil)
			require.NoError(t, delErr)
		},
		doc: fmt.Sprintf(
			"version: 2\nconnections:\n  %s: {type: azureBlobStorage, accountName: %s, container: %s, endpoint: \"%s\", "+
				"accountKey: {fromEnv: AZ_KEY}}\n%s",
			connName,
			azurite.AccountName,
			container,
			service,
			controlDoc(connName, ""),
		),
		env: map[string]string{"AZ_KEY": azurite.AccountKey},
	}, nil)
}
