//go:build docker

package relaycore_test

import (
	"crypto/rand"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/azure/azurite"
)

const azuriteImage = "mcr.microsoft.com/azure-storage/azurite:3.35.0"

// The flag sources on Azure Blob Storage (Azurite), without and with a prefix on the connection: a new flag set file,
// a changed flag file and a removed flag set file are live after one poll, and a poll over files that did not change
// reads no blob.
func TestE2E_FlagSourcesAzure(t *testing.T) {
	t.Parallel()

	emulator, err := azurite.Run(t.Context(), azuriteImage, testcontainers.WithCmd(
		"azurite", "--blobHost", "0.0.0.0", "--queueHost", "0.0.0.0", "--tableHost", "0.0.0.0", "--skipApiVersionCheck",
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(emulator)) })

	base, err := emulator.BlobServiceURL(t.Context())
	require.NoError(t, err)

	cred, err := azblob.NewSharedKeyCredential(azurite.AccountName, azurite.AccountKey)
	require.NoError(t, err)

	client, err := azblob.NewClientWithSharedKeyCredential(base+"/"+azurite.AccountName, cred, nil)
	require.NoError(t, err)

	tests := []struct {
		name   string
		prefix string
	}{
		{name: "no connection prefix"},
		{name: "a connection prefix", prefix: "teams/a"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			container := "c" + strings.ToLower(rand.Text())
			_, err := client.CreateContainer(t.Context(), container, nil)
			require.NoError(t, err)

			wire := startCloudWire(t, base)
			below := func(key string) string { return key }

			conn := "    type: azureBlobStorage\n    accountName: " + azurite.AccountName + "\n    container: " + container +
				"\n    endpoint: " + wire.URL + "/" + azurite.AccountName + "\n    accountKey: {fromEnv: AZKEY}\n"

			if tt.prefix != "" {
				conn += "    prefix: " + tt.prefix + "\n"
				below = func(key string) string { return tt.prefix + "/" + key }
			}

			sink := newSpanSink(t)

			runFlags(t, &flagStore{
				tune: sink.tune,
				env:  map[string]string{"AZKEY": azurite.AccountKey},
				put: func(key string, data []byte) {
					_, putErr := client.UploadBuffer(t.Context(), container, below(key), data, nil)
					require.NoError(t, putErr)
				},
				remove: func(key string) {
					_, delErr := client.DeleteBlob(t.Context(), container, below(key), nil)
					require.NoError(t, delErr)
				},
				doc: "version: 2\nconnections:\n  src:\n" + conn +
					flagTail("    - {connection: src, prefix: flagsets/}\n", ""),
				after: func(t *testing.T, poll func()) {
					t.Helper()

					lists, reads := wire.lists.Load(), wire.reads.Load()
					assert.Positive(t, reads, "the cold start read the flag set file and the flag file")

					poll()

					assert.Positive(t, wire.lists.Load()-lists, "the round lists")
					sink.assertClientSpans(t, wire, azurite.AccountKey)
					assert.Zero(t, wire.reads.Load()-reads, "no blob is read: no marker moved")
				},
			})
		})
	}
}
