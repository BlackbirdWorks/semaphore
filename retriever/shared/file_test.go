package shared_test

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

// hookFS opens the files of dir and runs during(path) on the first Read, which is the moment a writer
// rewrites the file in place in the tests. limit, when positive, caps the bytes that a read returns.
type hookFS struct {
	during func(path string)
	dir    string
	limit  int
}

func (h hookFS) Open(name string) (fs.File, error) {
	path := filepath.Join(h.dir, name)

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening: %w", err)
	}

	return &hookFile{File: f, path: path, during: h.during, limit: h.limit}, nil
}

type hookFile struct {
	*os.File

	during func(path string)
	path   string
	limit  int
	once   sync.Once
}

func (f *hookFile) Read(buf []byte) (int, error) {
	f.once.Do(func() {
		if f.during != nil {
			f.during(f.path)
		}
	})

	if f.limit > 0 && len(buf) > f.limit {
		buf = buf[:f.limit]

		n, err := f.File.Read(buf)
		if err == nil {
			return n, io.EOF
		}

		return n, err
	}

	return f.File.Read(buf)
}

const errUnstableMsg = "reading the file: the file changed while it was being read"

func TestReadFile_Stability(t *testing.T) {
	t.Parallel()

	const content = "flag-a: {}\nflag-b: {}\n"

	tests := []struct {
		wantErr    error
		during     func(path string)
		name       string
		wantErrMsg string
		wantBody   string
		limit      int
	}{
		{name: "unchanged file is returned", wantBody: content},
		{
			name: "rewrite in place that truncates",
			during: func(path string) {
				_ = os.WriteFile(path, []byte("flag-a: {}\n"), 0o600)
			},
			wantErr:    shared.ErrUnstable,
			wantErrMsg: errUnstableMsg,
		},
		{
			name: "rewrite in place with the same size and a new modification time",
			during: func(path string) {
				_ = os.Chtimes(path, time.Unix(2_000_000_000, 0), time.Unix(2_000_000_000, 0))
			},
			wantErr:    shared.ErrUnstable,
			wantErrMsg: errUnstableMsg,
		},
		{
			name:       "fewer bytes read than the size of the file",
			limit:      5,
			wantErr:    shared.ErrUnstable,
			wantErrMsg: errUnstableMsg,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "flags.yaml"), []byte(content), 0o600))

			got, err := shared.ReadFile(hookFS{dir: dir, during: tt.during, limit: tt.limit}, "flags.yaml")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.EqualError(t, err, tt.wantErrMsg)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, string(got))
		})
	}
}

func TestReadFile_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantIs       error
		name         string
		path         string
		wantContains string
	}{
		{
			name:         "missing file through FS",
			path:         "missing.yaml",
			wantContains: "reading the file: ",
			wantIs:       fs.ErrNotExist,
		},
		{
			name:         "path is a directory",
			path:         "sub",
			wantContains: "reading the file: read ",
			wantIs:       nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(dir, "sub"), 0o750))

			got, err := shared.ReadFile(hookFS{dir: dir}, tt.path)
			require.ErrorContains(t, err, tt.wantContains)

			if tt.wantIs != nil {
				require.ErrorIs(t, err, tt.wantIs)
			}

			assert.Nil(t, got)
		})
	}
}

func TestReadFile_OperatingSystem(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "flags.yaml")
	require.NoError(t, os.WriteFile(path, []byte("flag-a: {}\n"), 0o600))

	got, err := shared.ReadFile(nil, path)
	require.NoError(t, err)
	assert.Equal(t, "flag-a: {}\n", string(got))

	got, err = shared.ReadFile(nil, filepath.Join(filepath.Dir(path), "missing.yaml"))
	require.ErrorIs(t, err, fs.ErrNotExist)
	assert.Nil(t, got)
}

func TestReadFile_SizeLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		size   int64
		tooBig bool
	}{
		{name: "at the limit", size: boundedio.DefaultMaxFileBytes},
		{name: "one byte over", size: boundedio.DefaultMaxFileBytes + 1, tooBig: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			path := filepath.Join(dir, "flags.yaml")

			file, err := os.Create(path)
			require.NoError(t, err)
			require.NoError(t, file.Truncate(tt.size))
			require.NoError(t, file.Close())

			got, err := shared.ReadFile(nil, path)

			if tt.tooBig {
				require.ErrorIs(t, err, boundedio.ErrTooLarge)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, int(tt.size))
		})
	}
}
