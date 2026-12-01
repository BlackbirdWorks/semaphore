package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const (
	controlConnPath = "controlPlane" + ".connection"
	accessID        = "access-id"
)

func TestFileConnectionAndControlPlane(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{
			name:    "file without a path",
			doc:     "version: 2\nconnections:\n  disk: {type: file}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.disk.path",
		},
		{
			name:    "file with an s3 key",
			doc:     "version: 2\nconnections:\n  disk: {type: file, path: /x, bucket: b}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.disk.bucket",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tcase.doc), nil, bootstrap.LoadOptions{})
			if tcase.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.TypeFile, cfg.Connections["disk"].Type())
				assert.Equal(t, "/srv/control", cfg.Connections["disk"].File.Path)

				return
			}

			require.ErrorIs(t, err, tcase.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tcase.wantPath, perr.Path)
		})
	}
}
