package gcstorageretriever_test

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever/gcstorageretriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// TestRetriever_Retrieve_BodyLimit is the answer to an object at the limit of [shared.MaxBodyBytes] and to one byte
// more.
func TestRetriever_Retrieve_BodyLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		size    int
		wantErr bool
	}{
		{name: "an object at the limit is read", size: int(shared.MaxBodyBytes)},
		{name: "an object one byte over the limit is refused", size: int(shared.MaxBodyBytes) + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			file := filepath.Join(t.TempDir(), "big.yaml")
			require.NoError(t, os.WriteFile(file, bytes.Repeat([]byte("a"), tt.size), 0o600))

			mocked := testhelpers.NewMockedGCS(t)
			mocked.WithFiles(t, bucket, map[string]string{file: "big.yaml"})

			ret := &gcstorageretriever.Retriever{
				Bucket: bucket, Object: "big.yaml",
				Options: []option.ClientOption{
					option.WithoutAuthentication(),
					option.WithHTTPClient(&http.Client{Transport: mocked.Server.HTTPClient().Transport}),
				},
			}

			got, err := ret.Retrieve(t.Context())
			if tt.wantErr {
				require.ErrorIs(t, err, boundedio.ErrTooLarge)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, tt.size)
		})
	}
}
