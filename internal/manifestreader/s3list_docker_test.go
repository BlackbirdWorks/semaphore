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

// connControl is the name of the connection of the S3 tests.
// The listing of an S3 prefix pages through the whole bucket, sorted, with the token of each page.
const connControl = "control"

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

	// the default page is the largest page of S3: the listing continues with the token of the page before
	first, err := store.List(t.Context(), manifestreader.ListRequest{Prefix: listPrefix})
	require.NoError(t, err)
	require.Len(t, first.Entries, manifestreader.MaxPage)
	assert.Equal(t, "sets/00000.yaml", first.Entries[0].Key)
	assert.EqualValues(t, 1, first.Entries[0].Size)
	assert.NotEmpty(t, first.Entries[0].Marker)
	assert.NotEmpty(t, first.Next)

	second, err := store.List(t.Context(), manifestreader.ListRequest{Prefix: listPrefix, Token: first.Next})
	require.NoError(t, err)
	require.Len(t, second.Entries, keys-manifestreader.MaxPage)
	assert.Equal(t, "sets/01099.yaml", second.Entries[len(second.Entries)-1].Key)
	assert.Empty(t, second.Next)

	// a smaller page, and every key once
	all := listAll(t, store, listPrefix, 300)
	require.Len(t, all, keys)

	none, err := store.List(t.Context(), manifestreader.ListRequest{Prefix: "nothing/", Limit: 10})
	require.NoError(t, err)
	assert.Empty(t, none.Entries)
	assert.Empty(t, none.Next)
}

// Head gives the entry that List gives for the key (marker, size, time) with one HeadObject, and a missing key is
// not found.
func TestS3Store_Head(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "head")
	srv.PutObject(t, bucket, "flags/a.yaml", []byte("abc"))

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}))

	store := manifestreader.NewS3Store(fac, connControl, bucket)
	assert.True(t, store.CanHead())

	page, err := store.List(t.Context(), manifestreader.ListRequest{Prefix: "flags/"})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)

	got, err := store.Head(t.Context(), "flags/a.yaml")
	require.NoError(t, err)
	assert.Equal(t, page.Entries[0], got)

	_, err = store.Head(t.Context(), "flags/missing.yaml")
	require.ErrorIs(t, err, manifestreader.ErrNotFound)
}
