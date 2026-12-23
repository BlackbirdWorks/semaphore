package bitbucketretriever_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever/bitbucketretriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
)

// flagsFile is the path of the flag file the tests of this package ask for.
const (
	flagsFile  = "flags.yaml"
	mainBranch = "main"
)

// TestRetriever_Retrieve_BodyLimit is the answer to a body at the limit of [shared.MaxBodyBytes] and to one byte more.
func TestRetriever_Retrieve_BodyLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		size     int64
		wantSize int
		wantErr  bool
	}{
		{name: "a body at the limit is read", size: shared.MaxBodyBytes, wantSize: int(shared.MaxBodyBytes)},
		{name: "a body one byte over the limit is refused", size: shared.MaxBodyBytes + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ret := bitbucketretriever.Retriever{RepositorySlug: "org/repo", FilePath: flagsFile}
			ret.SetHTTPClient(mock.BodyHTTP{Size: tt.size})

			got, err := ret.Retrieve(t.Context())
			if tt.wantErr {
				require.ErrorIs(t, err, boundedio.ErrTooLarge)
				assert.Empty(t, got)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, tt.wantSize)
		})
	}
}
