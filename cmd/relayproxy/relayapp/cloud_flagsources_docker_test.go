//go:build docker

package relayapp_test

import (
	"crypto/rand"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/azure/azurite"
)

// The relay on Azure Blob Storage (Azurite).
func TestE2E_RelayAzureSource(t *testing.T) {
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

	container := "c" + strings.ToLower(rand.Text())
	_, err = client.CreateContainer(t.Context(), container, nil)
	require.NoError(t, err)

	runCloudRelay(t, &remoteStore{
		connection: "    type: azureBlobStorage\n    accountName: " + azurite.AccountName + "\n    container: " + container +
			"\n    endpoint: " + service + "\n    accountKey: {fromEnv: " + azureKeyEnv + "}\n    prefix: teams/a\n",
		put: func(key string, data []byte) {
			_, putErr := client.UploadBuffer(t.Context(), container, "teams/a/"+key, data, nil)
			require.NoError(t, putErr)
		},
		remove: func(key string) {
			_, delErr := client.DeleteBlob(t.Context(), container, "teams/a/"+key, nil)
			require.NoError(t, delErr)
		},
	}, map[string]string{azureKeyEnv: azurite.AccountKey})
}
