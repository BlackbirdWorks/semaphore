package shared_test

import (
	"io"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

func TestFetch_BodyLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		size    int64
		wantErr bool
	}{
		{name: "a body at the limit is read", size: shared.MaxBodyBytes},
		{name: "a body one byte over the limit is refused", size: shared.MaxBodyBytes + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := io.NopCloser(io.LimitReader(zeros{}, tt.size))

			got, err := shared.Fetch(t.Context(), &shared.Request{
				URL: "http://flags.example.invalid/flags.yaml", Client: bodyClient{body: body},
			})
			if tt.wantErr {
				require.ErrorIs(t, err, boundedio.ErrTooLarge)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, int(tt.size))
		})
	}
}

func TestReadFile_Limit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		size    int
		wantErr bool
	}{
		{name: "a file at the limit is read", size: int(shared.MaxBodyBytes)},
		{name: "a file one byte over the limit is refused", size: int(shared.MaxBodyBytes) + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fsys := fstest.MapFS{"flags.yaml": {Data: make([]byte, tt.size)}}

			got, err := shared.ReadFile(fsys, "flags.yaml")
			if tt.wantErr {
				require.ErrorIs(t, err, boundedio.ErrTooLarge)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, tt.size)
		})
	}
}

// zeros is a reader of zero bytes without an end.
type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)

	return len(p), nil
}
