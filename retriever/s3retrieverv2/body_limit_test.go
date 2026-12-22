package s3retrieverv2_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever/shared"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const flagsYAMLKey = "flags.yaml"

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

			mockS3 := &testhelpers.S3PrefixMock{}
			mockS3.Put(flagsYAMLKey, strings.Repeat("a", tt.size))

			ret := cfg{Item: flagsYAMLKey}.build()
			ret.SetDownloader(mockS3)
			require.NoError(t, ret.Init(t.Context(), nil))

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
