//go:build docker

package azureexporter_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/azure/azurite"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/azureexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const containerName = "testcontainer"

func TestAzureBlobStorage_Export(t *testing.T) {
	t.Parallel()

	hostname, _ := os.Hostname()
	tests := []struct {
		wantErr      assert.ErrorAssertionFunc
		exporter     azureexporter.Exporter
		name         string
		wantBlobName string
		events       []exporter.ExportableEvent
	}{
		{
			name: "Should insert 1 file in the root of the container",
			exporter: azureexporter.Exporter{
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^flag-variation-" + hostname + "-[0-9]*\\.json$",
		},
		{
			name: "Should insert 1 file with a path in the container",
			exporter: azureexporter.Exporter{
				Path:        "random/path",
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^random/path/flag-variation-" + hostname + "-[0-9]*\\.json$",
		},
		{
			name: "Should insert 1 file in the root of the container as CSV",
			exporter: azureexporter.Exporter{
				Format:      "csv",
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^flag-variation-" + hostname + "-[0-9]*\\.csv",
		},
		{
			name: "Should insert 1 file with a custom filename",
			exporter: azureexporter.Exporter{
				Filename:    "test-json-{{ .Timestamp}}-{{ .Hostname}}.{{ .Format}}",
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^test-json-[0-9]*-" + hostname + "\\.json$",
		},
		{
			name: "Should error with invalid file name",
			exporter: azureexporter.Exporter{
				Filename:    "{{ .InvalidField}}",
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error with invalid csv formatter",
			exporter: azureexporter.Exporter{
				Format:      "csv",
				CsvTemplate: "{{ .Foo}}",
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error with empty container",
			exporter: azureexporter.Exporter{
				Container:   "",
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr: assert.Error,
		},
		{
			name:     "Should error with nil container",
			exporter: azureexporter.Exporter{},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error if no account name provided",
			exporter: azureexporter.Exporter{
				AccountName: "",
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error if cred creation fails",
			exporter: azureexporter.Exporter{
				AccountName: "wrong name",
				AccountKey:  azurite.AccountKey,
				Container:   containerName,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr: assert.Error,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			container, client := setupTest(t)
			defer tearDown(t, container)

			blobServiceURL, err := container.BlobServiceURL(context.Background())
			require.NoError(t, err)

			tt.exporter.ServiceURL = fmt.Sprintf("%s/%s", blobServiceURL, azurite.AccountName)
			err = tt.exporter.Export(context.Background(), slog.Default(), tt.events)
			tt.wantErr(t, err, "Export() error")

			if err == nil {
				files := make([]string, 0)

				pager := client.NewListBlobsFlatPager(containerName, nil)
				for pager.More() {
					page, nextPageErr := pager.NextPage(context.Background())
					require.NoError(t, nextPageErr)

					for _, blob := range page.Segment.BlobItems {
						files = append(files, *blob.Name)
					}
				}

				assert.Len(t, files, 1, "should have one file")
				assert.Regexp(t, tt.wantBlobName, files[0], "filename should match")
			}
		})
	}
}

func TestAzureBlobStorage_IsBulk(t *testing.T) {
	t.Parallel()

	e := azureexporter.Exporter{}
	assert.True(t, e.IsBulk(), "exporter is a bulk exporter")
}

func setupTest(t *testing.T) (*azurite.Container, *azblob.Client) {
	t.Helper()

	ctx := context.Background()
	azuriteContainer, err := azurite.Run(
		ctx,
		"mcr.microsoft.com/azure-storage/azurite:3.35.0",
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

	tmp, err := azuriteContainer.BlobServiceURL(ctx)
	require.NoError(t, err)

	blobServiceURL := fmt.Sprintf("%s/%s", tmp, azurite.AccountName)
	client, err := azblob.NewClientWithSharedKeyCredential(blobServiceURL, cred, nil)
	require.NoError(t, err)

	_, err = client.CreateContainer(context.TODO(), containerName, nil)
	require.NoError(t, err)

	return azuriteContainer, client
}

func tearDown(t *testing.T, container *azurite.Container) {
	t.Helper()

	err := testcontainers.TerminateContainer(container)
	require.NoError(t, err)
}

func TestAzureBlobStorage_Export_FlushesOfOneSecond(t *testing.T) {
	t.Parallel()

	const flushes = 4

	container, client := setupTest(t)
	defer tearDown(t, container)

	blobServiceURL, err := container.BlobServiceURL(context.Background())
	require.NoError(t, err)

	exp := azureexporter.Exporter{
		Container:   containerName,
		AccountName: azurite.AccountName,
		AccountKey:  azurite.AccountKey,
		ServiceURL:  fmt.Sprintf("%s/%s", blobServiceURL, azurite.AccountName),
	}

	want := make([]string, 0, 3*flushes)

	// the clock of the test package is frozen: every flush has the same second
	for flush := range flushes {
		batch := make([]exporter.ExportableEvent, 0, 3)

		for i := range 3 {
			event := &exporter.FeatureEvent{
				Kind: "feature", ContextKind: "user", Key: fixtures.FlagKeyMy, Source: "SERVER",
				UserKey: fmt.Sprintf("flush%d-user%d", flush, i), CreationDate: 1617970547,
			}
			line, formatErr := event.FormatInJSON()
			require.NoError(t, formatErr)

			batch = append(batch, event)
			want = append(want, strings.TrimSuffix(string(line), "\n"))
		}

		require.NoError(t, exp.Export(context.Background(), slog.New(slog.DiscardHandler), batch))
	}

	var (
		blobs int
		got   []string
	)

	pager := client.NewListBlobsFlatPager(containerName, nil)
	for pager.More() {
		page, nextPageErr := pager.NextPage(context.Background())
		require.NoError(t, nextPageErr)

		for _, blob := range page.Segment.BlobItems {
			blobs++

			resp, downloadErr := client.DownloadStream(context.Background(), containerName, *blob.Name, nil)
			require.NoError(t, downloadErr)

			content, readErr := io.ReadAll(resp.Body)
			require.NoError(t, readErr)
			require.NoError(t, resp.Body.Close())

			got = append(got, strings.Split(strings.TrimSpace(string(content)), "\n")...)
		}
	}

	assert.Equal(t, flushes, blobs)
	assert.ElementsMatch(t, want, got)
}
