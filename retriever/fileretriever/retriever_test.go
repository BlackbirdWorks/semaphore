package fileretriever_test

import (
	"context"
	"errors"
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

	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
)

const expectedFile = `test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 0
        false_var: 100
  defaultRule:
    variation: false_var
  trackEvents: false

test-flag2:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "not-a-key"
      percentage:
        true_var: 0
        false_var: 100
  defaultRule:
    variation: false_var
  trackEvents: false
`

const errUnstableMsg = "reading the file: the file changed while it was being read"

// hookFS opens the files of dir and runs during(path) on the first Read, which is the moment a writer
// rewrites the file in place in the tests. limit, when positive, caps the bytes that a read returns.
type hookFS struct {
	during func(path string)
	dir    string
	limit  int
}

type hookFile struct {
	*os.File

	during func(path string)
	path   string
	limit  int
	once   sync.Once
}

func Test_localRetriever_Retrieve(t *testing.T) {
	t.Parallel()

	type fields struct {
		path string
	}

	tests := []struct {
		name    string
		fields  fields
		want    []byte
		wantErr bool
	}{
		{
			name: "File exists",
			fields: fields{
				path: "./testdata/flag-config.yaml",
			},
			want:    []byte(expectedFile),
			wantErr: false,
		},
		{
			name: "File does not exists",
			fields: fields{
				path: "./testdata/test-not-exist.yaml",
			},
			want:    nil,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			l := fileretriever.Retriever{Path: tt.fields.path}

			got, err := l.Retrieve(context.Background())
			if tt.wantErr {
				assert.Error(t, err, "retrieve() error = %v, wantErr %v", err, tt.wantErr)

				return
			}

			assert.Equal(t, string(tt.want), string(got))
		})
	}
}

func (h hookFS) Open(name string) (fs.File, error) {
	path := filepath.Join(h.dir, name)

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening: %w", err)
	}

	return &hookFile{File: f, path: path, during: h.during, limit: h.limit}, nil
}

func (f *hookFile) Read(buf []byte) (int, error) {
	f.once.Do(func() {
		if f.during != nil {
			f.during(f.path)
		}
	})

	if f.limit > 0 && len(buf) > f.limit {
		buf = buf[:f.limit]

		read, err := f.File.Read(buf)
		if err == nil || errors.Is(err, io.EOF) {
			return read, io.EOF
		}

		return read, fmt.Errorf("read limited file: %w", err)
	}

	got, callErr := f.File.Read(buf)
	if errors.Is(callErr, io.EOF) {
		return got, io.EOF
	}

	if callErr != nil {
		return got, fmt.Errorf("read file: %w", callErr)
	}

	return got, nil
}

func TestRetriever_Retrieve_Stability(t *testing.T) {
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
				//nolint:errcheck // test fault-injection callback; Retrieve asserts ErrUnstable
				_ = os.WriteFile(path, []byte("flag-a: {}\n"), 0o600)
			},
			wantErr:    fileretriever.ErrUnstable,
			wantErrMsg: "file retriever: " + errUnstableMsg,
		},
		{
			name: "rewrite in place with the same size and a new modification time",
			during: func(path string) {
				//nolint:errcheck // test fault-injection callback; Retrieve asserts ErrUnstable
				_ = os.Chtimes(path, time.Unix(2_000_000_000, 0), time.Unix(2_000_000_000, 0))
			},
			wantErr:    fileretriever.ErrUnstable,
			wantErrMsg: "file retriever: " + errUnstableMsg,
		},
		{
			name:       "fewer bytes read than the size of the file",
			limit:      5,
			wantErr:    fileretriever.ErrUnstable,
			wantErrMsg: "file retriever: " + errUnstableMsg,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "flags.yaml"), []byte(content), 0o600))

			r := fileretriever.Retriever{
				Path: "flags.yaml",
				FS:   hookFS{dir: dir, during: tt.during, limit: tt.limit},
			}

			got, err := r.Retrieve(context.Background())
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

func TestRetriever_Retrieve_Errors(t *testing.T) {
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

			r := fileretriever.Retriever{Path: tt.path, FS: hookFS{dir: dir}}

			got, err := r.Retrieve(context.Background())
			require.ErrorContains(t, err, tt.wantContains)

			if tt.wantIs != nil {
				require.ErrorIs(t, err, tt.wantIs)
			}

			assert.Nil(t, got)
		})
	}
}
