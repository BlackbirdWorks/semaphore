package ofrepconformance_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// TestFixtureStore: ../ofrep-scenarios/store is the store that the Python suite copies for its relay. It is committed,
// not generated, so its manifest must agree with the bytes of its objects and with flags.yaml.
func TestFixtureStore(t *testing.T) {
	t.Parallel()

	const testKey = "authorized_token"

	dir := filepath.Join("..", "ofrep-scenarios")

	manifestBody, err := os.ReadFile(filepath.Join(dir, "store", "manifests", "stable.yaml"))
	require.NoError(t, err)

	manifest, _, err := controlplane.UnmarshalManifest(manifestBody)
	require.NoError(t, err)

	flags, err := os.ReadFile(filepath.Join(dir, "flags.yaml"))
	require.NoError(t, err)

	tests := []struct {
		name         string
		wantKind     string
		wantContains string // the object holds this text
		wantEqual    []byte // the object is exactly this, when set
	}{
		{name: "flagsets", wantKind: controlplane.KindFlagSets, wantContains: "- " + testKey},
		{name: "integration-flags", wantKind: controlplane.KindFlags, wantEqual: flags},
	}

	assert.Len(t, manifest.Objects, len(tests), "the manifest lists the objects of the table and no other")

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var entry *controlplane.ManifestObject

			for i := range manifest.Objects {
				if manifest.Objects[i].Name == tt.name {
					entry = &manifest.Objects[i]
				}
			}

			require.NotNil(t, entry, "the manifest lists the object")
			assert.Equal(t, tt.wantKind, entry.Kind)

			body, readErr := os.ReadFile(filepath.Join(dir, "store", filepath.FromSlash(entry.Key)))
			require.NoError(t, readErr, "the object is in the store at its key")

			sum := sha256.Sum256(body)
			digest := hex.EncodeToString(sum[:])

			assert.Equal(t, digest, entry.Checksum.Value, "the checksum is the sha256 of the bytes")
			assert.Equal(t, int64(len(body)), entry.Size, "the size is the length of the bytes")
			assert.Equal(t, path.Join("objects", "sha256", digest[:2], digest+".yaml"), entry.Key,
				"the key is the digest")
			assert.Equal(t, controlplane.AlgorithmSHA256, entry.Checksum.Algorithm)

			if tt.wantEqual != nil {
				assert.Equal(t, string(tt.wantEqual), string(body))
			}

			if tt.wantContains != "" {
				assert.Contains(t, string(body), tt.wantContains)
			}
		})
	}
}
