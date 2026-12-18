//go:build docker

package azblobstorageretriever_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/azure/azurite"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever/azblobstorageretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const containerName = "testcontainer"

func TestAzureBlobStorageRetriever(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retriever *azblobstorageretriever.Retriever
		name      string
		want      string
		wantErr   bool
	}{
		{
			name:    "File on Container",
			want:    "./testdata/flag-config.yaml",
			wantErr: false,
			retriever: &azblobstorageretriever.Retriever{
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
				Object:      fixtures.FlagConfigFile,
			},
		},
		{
			name: "File on Container with Context",
			retriever: &azblobstorageretriever.Retriever{
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
				Object:      fixtures.FlagConfigFile,
			},
			want:    "./testdata/flag-config.yaml",
			wantErr: false,
		},
		{
			name: "File not on Container",
			retriever: &azblobstorageretriever.Retriever{
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
				Object:      "feature-config.csv",
			},
			wantErr: true,
		},
		{
			name: "Should Err on Empty container",
			retriever: &azblobstorageretriever.Retriever{
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
				Object:      "feature-config.csv",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			container, _ := setupTest(t)
			defer tearDown(t, container)

			blobURL, err := container.BlobServiceURL(context.Background())
			require.NoError(t, err)

			tt.retriever.ServiceURL = fmt.Sprintf("%s/%s", blobURL, azurite.AccountName)
			err = tt.retriever.Init(logctx.With(context.Background(), slog.Default()), nil)
			require.NoError(t, err)

			defer func() {
				shutdownErr := tt.retriever.Shutdown(context.Background())
				assert.NoError(t, shutdownErr)
			}()

			got, err := tt.retriever.Retrieve(context.Background())
			assert.Equal(t, tt.wantErr, err != nil, "retrieve() error = %v, wantErr %v", err, tt.wantErr)

			if err == nil {
				want, readFileErr := os.ReadFile(tt.want)
				require.NoError(t, readFileErr)
				assert.Equal(t, string(want), string(got), "retrieve() got = %v, want %v", string(want), string(got))
			}
		})
	}
}

func TestInit(t *testing.T) {
	t.Parallel()

	t.Run("Should error when no account name", func(t *testing.T) {
		t.Parallel()

		retriever := azblobstorageretriever.Retriever{
			Container:  containerName,
			AccountKey: azurite.AccountKey,
			Object:     fixtures.FlagConfigFile,
		}
		err := retriever.Init(logctx.With(context.Background(), slog.Default()), nil)
		assert.EqualError(t, err, "unable to connect to Azure Blob Storage, \"AccountName\" cannot be empty")
	})

	t.Run("Should error when calling retrieve without init", func(t *testing.T) {
		t.Parallel()

		retriever := azblobstorageretriever.Retriever{
			Container:   containerName,
			AccountName: azurite.AccountName,
			AccountKey:  azurite.AccountKey,
			Object:      fixtures.FlagConfigFile,
		}
		got, err := retriever.Retrieve(context.Background())
		assert.Nil(t, got)
		assert.EqualError(t, err, "client is not initialized")
	})
}

func setupTest(t *testing.T) (*azurite.Container, *azblob.Client) {
	t.Helper()

	ctx := context.Background()
	azuriteContainer, err := azurite.Run(
		ctx,
		"mcr.microsoft.com/azure-storage/azurite:3.38.0",
		testcontainers.WithCmd(
			"azurite",
			"--blobHost",
			fixtures.UnspecifiedAddress,
			"--queueHost",
			fixtures.UnspecifiedAddress,
			"--tableHost",
			fixtures.UnspecifiedAddress,
			"--skipApiVersionCheck",
		),
	)
	require.NoError(t, err)

	cred, err := azblob.NewSharedKeyCredential(azurite.AccountName, azurite.AccountKey)
	require.NoError(t, err)

	blobURL, err := azuriteContainer.BlobServiceURL(ctx)
	require.NoError(t, err)

	blobServiceURL := fmt.Sprintf("%s/%s", blobURL, azurite.AccountName)
	client, err := azblob.NewClientWithSharedKeyCredential(blobServiceURL, cred, nil)
	require.NoError(t, err)

	_, err = client.CreateContainer(context.TODO(), containerName, nil)
	require.NoError(t, err)

	blobName := fixtures.FlagConfigFile
	blob, err := os.ReadFile("./testdata/" + blobName)
	require.NoError(t, err)

	_, err = client.UploadStream(context.TODO(), containerName, blobName, strings.NewReader(string(blob)), nil)
	require.NoError(t, err)

	return azuriteContainer, client
}

func tearDown(t *testing.T, container *azurite.Container) {
	t.Helper()

	err := testcontainers.TerminateContainer(container)
	require.NoError(t, err)
}
