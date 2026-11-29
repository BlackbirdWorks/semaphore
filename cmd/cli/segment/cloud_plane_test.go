package segment_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const (
	cloudSegsName = "segs"
	cloudSegsKey  = "segs.yaml"
)

// TestRun_planeOverCloudStores reads the manifest and its segments object from the fake of each cloud store, below a
// prefix, and resolves the segment from them, like the relay does.
func TestRun_planeOverCloudStores(t *testing.T) {
	t.Parallel()

	type store interface {
		Put(key string, content []byte) error
		Endpoint(base string) string
		http.Handler
	}

	tests := []struct {
		fake store
		conn func(endpoint string) string
		name string
	}{
		{
			name: "googleStorage", fake: cloudfake.NewGCS("pre"),
			conn: func(endpoint string) string {
				return "{type: googleStorage, bucket: " + cloudfake.GCSBucket + ", prefix: pre, endpoint: \"" + endpoint + "\"}"
			},
		},
		{
			name: "azureBlobStorage", fake: cloudfake.NewAzure("pre"),
			conn: func(endpoint string) string {
				return "{type: azureBlobStorage, accountName: " + cloudfake.AzureAccount + ", container: " +
					cloudfake.AzureContainer + ", prefix: pre, endpoint: \"" + endpoint + "\", accountKey: {fromEnv: AZ_KEY}}"
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := []byte(segmentsDoc)
			manifest := controlplane.Manifest{
				APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: planeChannel,
				Generation: 1,
				Objects: []controlplane.ManifestObject{{
					Name: cloudSegsName, Kind: controlplane.KindSegments, Connection: planeConn, Key: cloudSegsKey,
					Format: controlplane.FormatYAML, Checksum: controlplane.ChecksumOf(doc), Size: int64(len(doc)),
				}},
			}

			raw, err := json.Marshal(&manifest)
			require.NoError(t, err)
			require.NoError(t, tt.fake.Put("manifest.json", raw))
			require.NoError(t, tt.fake.Put(cloudSegsKey, doc))

			srv := httptest.NewServer(tt.fake)
			t.Cleanup(srv.Close)

			boot := "version: 2\nconnections:\n  fast: {type: valkey, addresses: [\"127.0.0.1:6380\"]}\n" +
				"  " + planeConn + ": " + tt.conn(tt.fake.Endpoint(srv.URL)) + "\n" +
				"controlPlane: {connection: " + planeConn + ", manifest: {key: manifest.json}}\n"
			segStore := admintest.New()

			var out, errOut bytes.Buffer

			deps := segment.Deps{
				Stdin:    strings.NewReader("a\nb\n"),
				ReadFile: func(string) ([]byte, error) { return []byte(boot), nil },
				LookupEnv: func(name string) (string, bool) {
					if name == "AZ_KEY" {
						return cloudfake.AzureKey(), true
					}

					return "", false
				},
				Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (segmentadmin.Store, error) {
					return segStore, nil
				},
			}

			err = segment.Run(t.Context(), []string{
				cmdImport, flagFrom, "-", flagConfig, "cloud.yaml", flagSegment, segVIP,
			}, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

			require.NoError(t, err, errOut.String())
			assert.Equal(t, []string{"a", "b"}, segStore.Members(liveKey))
		})
	}
}
