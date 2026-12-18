package azblobstorageretriever_test

import (
	"bytes"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever/azblobstorageretriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

// TestRetriever_Retrieve_BodyLimit is the answer to a blob at the limit of [shared.MaxBodyBytes] and to one byte more.
func TestRetriever_Retrieve_BodyLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		size    int
		wantErr bool
	}{
		{name: "a blob at the limit is read", size: int(shared.MaxBodyBytes)},
		{name: "a blob one byte over the limit is refused", size: int(shared.MaxBodyBytes) + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := cloudfake.NewAzure("")
			require.NoError(t, fake.Put(blobName, bytes.Repeat([]byte("a"), tt.size)))

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			ret := azblobstorageretriever.Retriever{
				Container: cloudfake.AzureContainer, Object: blobName, AccountName: cloudfake.AzureAccount,
				AccountKey: cloudfake.AzureKey(), ServiceURL: fake.Endpoint(srv.URL),
			}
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
