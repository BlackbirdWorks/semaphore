//go:build docker

package manifestreader_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// The listing of an S3 prefix pages through the whole bucket, sorted, and refuses a prefix that holds more keys than
// the limit.
func TestS3Store_List(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "list")

	const keys = 1100

	for i := range keys {
		srv.PutObject(t, bucket, fmt.Sprintf("sets/%05d.yaml", i), []byte("x"))
	}

	srv.PutObject(t, bucket, "other/a.yaml", []byte("x"))

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}))

	store := manifestreader.NewS3Store(fac, connControl, bucket)

	entries, err := store.List(t.Context(), manifestreader.ListRequest{Prefix: listPrefix, Limit: 5000})
	require.NoError(t, err)
	require.Len(t, entries, keys)
	assert.Equal(t, "sets/00000.yaml", entries[0].Key)
	assert.Equal(t, "sets/01099.yaml", entries[keys-1].Key)
	assert.EqualValues(t, 1, entries[0].Size)
	assert.NotEmpty(t, entries[0].Marker)

	_, err = store.List(t.Context(), manifestreader.ListRequest{Prefix: listPrefix, Limit: 1000})
	require.ErrorIs(t, err, manifestreader.ErrTooManyKeys)

	none, err := store.List(t.Context(), manifestreader.ListRequest{Prefix: "nothing/", Limit: 10})
	require.NoError(t, err)
	assert.Empty(t, none)
}
