package manifest_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/generate/manifest"
)

func TestNewManifest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		config         string
		wantErr        string
		wantManifest   string
		setDestination bool
	}{
		{
			name:           "should error if config file does not exist",
			config:         "testdata/invalid.yaml",
			setDestination: true,
			wantErr:        "loading the configuration of the manifest: impossible to find config file testdata/invalid.yaml",
		},
		{
			name:           "should generate the manifest if config file exists",
			config:         "testdata/input/flag.goff.yaml",
			setDestination: true,
			wantManifest:   "testdata/output/flag.goff.json",
		},
		{
			name:           "should error if no destination provided",
			config:         "testdata/input/flag.goff.yaml",
			setDestination: false,
			wantErr:        "--flag_manifest_destination is mandatory",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			destination := ""
			if tt.setDestination {
				destination = filepath.Join(t.TempDir(), "manifest.json")
			}

			mfst, err := manifest.NewManifest(t.Context(), tt.config, "", destination)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			_, err = mfst.Generate(t.Context())
			require.NoError(t, err)
			want, err := os.ReadFile(tt.wantManifest)
			require.NoError(t, err)
			got, err := os.ReadFile(destination)
			require.NoError(t, err)
			assert.Equal(t, string(want), string(got))
		})
	}
}

// The manifest is written through the WriteFile seam, with the mode 0600, and the flag file is read through ReadFile.
func TestManifest_Seams(t *testing.T) {
	t.Parallel()

	var (
		path string
		perm os.FileMode
		data []byte
	)

	mfst, err := manifest.NewManifestWith(t.Context(), manifest.Seams{
		ReadFile: func(string) ([]byte, error) {
			return []byte("flag-a:\n  variations:\n    on: true\n    off: false\n" +
				"  metadata:\n    defaultValue: false\n  defaultRule:\n    variation: on\n"), nil
		},
		WriteFile: func(p string, d []byte, m os.FileMode) error {
			path, data, perm = p, d, m

			return nil
		},
	}, "/fake/flags.yaml", "yaml", "/out/manifest.json")
	require.NoError(t, err)

	_, err = mfst.Generate(t.Context())
	require.NoError(t, err)

	assert.Equal(t, "/out/manifest.json", path)
	assert.Equal(t, os.FileMode(0o600), perm)
	assert.Contains(t, string(data), "flag-a")
}
