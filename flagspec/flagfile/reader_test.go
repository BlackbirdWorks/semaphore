package flagfile_test

import (
	"io/fs"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/modules/core/legacy"
)

const (
	pathBJSON = "/b/flags.semaphore.json"
	pathAYAML = "/a/flags.semaphore.yaml"
)

const inFlags = "/in/flags.yaml"

// The files are read through the seam and found by reading: no stat comes before the read.
func TestReader_Read(t *testing.T) {
	t.Parallel()

	denied := &fs.PathError{Op: "open", Path: "x", Err: fs.ErrPermission}

	tests := []struct {
		wantErrIs  error
		files      map[string]error
		unlooked   map[string]bool
		name       string
		path       string
		wantPath   string
		wantErr    string
		wantLegacy bool
	}{
		{
			name:     "an explicit path",
			path:     inFlags,
			files:    map[string]error{inFlags: nil},
			wantPath: inFlags,
		},
		{
			name: "an explicit path that is not there", path: "/in/none.yaml", files: map[string]error{},
			wantErr: "impossible to find config file /in/none.yaml",
		},
		{
			name:      "an explicit path that cannot be read",
			path:      "/in/x.yaml",
			files:     map[string]error{"/in/x.yaml": denied},
			wantErr:   "read config file /in/x.yaml: ",
			wantErrIs: fs.ErrPermission,
		},
		{
			name:     "the first default location",
			files:    map[string]error{pathBJSON: nil},
			wantPath: pathBJSON,
		},
		{
			name: "the legacy name is reported", files: map[string]error{"/a/flags.goff.yml": nil},
			wantPath: "/a/flags.goff.yml", wantLegacy: true,
		},
		{
			name:      "a default file that cannot be read stops the search",
			files:     map[string]error{pathAYAML: denied},
			wantErr:   "read config file /a/flags.semaphore.yaml: ",
			wantErrIs: fs.ErrPermission,
		},
		{
			name:     "a default location that cannot be entered is skipped",
			files:    map[string]error{pathAYAML: denied, pathBJSON: nil},
			unlooked: map[string]bool{pathAYAML: true},
			wantPath: pathBJSON,
		},
		{
			name:     "no file after locations that cannot be entered lists the locations",
			files:    map[string]error{pathAYAML: denied, "/b/flags.semaphore.yaml": denied},
			unlooked: map[string]bool{pathAYAML: true, "/b/flags.semaphore.yaml": true},
			wantErr:  "impossible to find config file in the default locations [/a/,/b/]",
		},
		{
			name:    "nothing in the locations",
			files:   map[string]error{},
			wantErr: "impossible to find config file in the default locations [/a/,/b/]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var warned []string

			reader := flagfile.Reader{
				ReadFile: func(name string) ([]byte, error) {
					err, ok := tt.files[name]
					if !ok {
						return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
					}

					return []byte("data"), err
				},
				Stat: func(name string) (fs.FileInfo, error) {
					if tt.unlooked[name] {
						return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrPermission}
					}

					return os.Stat(".")
				},
				Warner: legacy.NewWarner(func(kind, _ string) { warned = append(warned, kind) }),
			}

			file, err := reader.Read(tt.path, "yaml", []string{"/a/", "/b/"})

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				if tt.wantErrIs != nil {
					require.ErrorIs(t, err, tt.wantErrIs)
				}

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantPath, file.Path)
			assert.Equal(t, "data", string(file.Data))
			assert.Equal(t, tt.wantLegacy, len(warned) == 1)
		})
	}
}

// The package functions read the files of the machine and report a directory as a read failure.
func TestRead_Directory(t *testing.T) {
	t.Parallel()

	_, err := flagfile.Read(t.TempDir(), "yaml", nil, nil)
	require.ErrorContains(t, err, "read config file")
	require.Error(t, err)
	assert.NotErrorIs(t, err, os.ErrNotExist)
}
