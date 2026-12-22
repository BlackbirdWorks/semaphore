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
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const containerName = "testcontainer"

type exportCase struct {
	wantErr      assert.ErrorAssertionFunc
	exporter     *azureexporter.Exporter
	name         string
	wantBlobName string
	events       []exporter.ExportableEvent
	// batches, when set, replaces events: one Export call per batch, all inside the frozen clock of the package.
	batches [][]exporter.ExportableEvent
	// wantLines are all the lines of all the blobs of a row with batches (in any order).
	wantLines []string
	// wantBlobs is the number of blobs in the container; zero means one blob.
	wantBlobs int
}

// flushedEvents returns flushes batches of perFlush events with different user keys, and their JSON lines.
func flushedEvents(flushes, perFlush int) ([][]exporter.ExportableEvent, []string) {
	batches := make([][]exporter.ExportableEvent, 0, flushes)
	lines := make([]string, 0, flushes*perFlush)

	for flush := range flushes {
		batch := make([]exporter.ExportableEvent, 0, perFlush)

		for i := range perFlush {
			event := &exporter.FeatureEvent{
				Kind: "feature", ContextKind: "user", Key: fixtures.FlagKeyMy, Source: "SERVER",
				UserKey: fmt.Sprintf("flush%d-user%d", flush, i), CreationDate: 1617970547,
				Variation: "",
				Value:     nil,
				Default:   false,
				Version:   "",
				Metadata:  nil,
			}
			//nolint:errcheck // controlled fixture event formatting in test
			line, _ := event.FormatInJSON()

			batch = append(batch, event)
			lines = append(lines, strings.TrimSuffix(string(line), "\n"))
		}

		batches = append(batches, batch)
	}

	return batches, lines
}

func TestAzureBlobStorage_Export(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()
	flushes, flushLines := flushedEvents(4, 3)

	tests := []exportCase{
		{
			name: "4 flushes in one second give 4 blobs",
			exporter: &azureexporter.Exporter{
				Container:   containerName,
				AccountName: azurite.AccountName,
				AccountKey:  azurite.AccountKey,
			},
			batches:      flushes,
			wantLines:    flushLines,
			wantBlobs:    4,
			wantErr:      assert.NoError,
			wantBlobName: "^flag-variation-" + hostname + "-[0-9]{25}\\.json$",
		},
		{
			name: "Should insert 1 file in the root of the container",
			exporter: &azureexporter.Exporter{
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^flag-variation-" + hostname + "-[0-9]*\\.json$",
		},
		{
			name: "Should insert 1 file with a path in the container",
			exporter: &azureexporter.Exporter{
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^random/path/flag-variation-" + hostname + "-[0-9]*\\.json$",
		},
		{
			name: "Should insert 1 file in the root of the container as CSV",
			exporter: &azureexporter.Exporter{
				Format:      formatCSV,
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^flag-variation-" + hostname + "-[0-9]*\\.csv",
		},
		{
			name: "Should insert 1 file with a custom filename",
			exporter: &azureexporter.Exporter{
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr:      assert.NoError,
			wantBlobName: "^test-json-[0-9]*-" + hostname + "\\.json$",
		},
		{
			name: "Should error with invalid file name",
			exporter: &azureexporter.Exporter{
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error with invalid csv formatter",
			exporter: &azureexporter.Exporter{
				Format:      formatCSV,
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error with empty container",
			exporter: &azureexporter.Exporter{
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: assert.Error,
		},
		{
			name:     "Should error with nil container",
			exporter: &azureexporter.Exporter{},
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error if no account name provided",
			exporter: &azureexporter.Exporter{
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "Should error if cred creation fails",
			exporter: &azureexporter.Exporter{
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: assert.Error,
		},
	}

	for i := range tests {
		tt := &tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runExportCase(t, tt)
		})
	}
}

func runExportCase(t *testing.T, tt *exportCase) {
	t.Helper()

	container, client := setupTest(t)
	defer tearDown(t, container)

	blobServiceURL, err := container.BlobServiceURL(context.Background())
	require.NoError(t, err)

	tt.exporter.ServiceURL = fmt.Sprintf("%s/%s", blobServiceURL, azurite.AccountName)

	batches := tt.batches
	if len(batches) == 0 {
		batches = [][]exporter.ExportableEvent{tt.events}
	}

	for _, batch := range batches {
		err = tt.exporter.Export(logctx.With(context.Background(), slog.Default()), batch)
		if err != nil {
			break
		}
	}

	tt.wantErr(t, err, "Export() error")

	if err == nil {
		files := make([]string, 0)
		got := make([]string, 0, len(tt.wantLines))

		pager := client.NewListBlobsFlatPager(containerName, nil)
		for pager.More() {
			page, nextPageErr := pager.NextPage(context.Background())
			require.NoError(t, nextPageErr)

			for _, blob := range page.Segment.BlobItems {
				files = append(files, *blob.Name)

				if len(tt.batches) == 0 {
					continue
				}

				resp, downloadErr := client.DownloadStream(context.Background(), containerName, *blob.Name, nil)
				require.NoError(t, downloadErr)

				content, readErr := io.ReadAll(resp.Body)
				require.NoError(t, readErr)
				require.NoError(t, resp.Body.Close())

				got = append(got, strings.Split(strings.TrimSpace(string(content)), "\n")...)
			}
		}

		assert.Len(t, files, max(tt.wantBlobs, 1), "wrong number of blobs")

		for _, file := range files {
			assert.Regexp(t, tt.wantBlobName, file, "filename should match")
		}

		if len(tt.batches) > 0 {
			assert.ElementsMatch(t, tt.wantLines, got, "events lost or duplicated")
		}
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
