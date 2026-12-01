//go:build docker

package s3store_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// listPrefix is the prefix the listing test lists below.
const listPrefix = "sets/"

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

	store := s3store.New(fac, connControl, bucket)

	// the default page is the largest page of S3: the listing continues with the token of the page before
	first, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.NoError(t, err)
	require.Len(t, first.Entries, objectstore.MaxPage)
	assert.Equal(t, "sets/00000.yaml", first.Entries[0].Key)
	assert.EqualValues(t, 1, first.Entries[0].Size)
	assert.NotEmpty(t, first.Entries[0].Marker)
	assert.NotEmpty(t, first.Next)

	second, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix, Token: first.Next})
	require.NoError(t, err)
	require.Len(t, second.Entries, keys-objectstore.MaxPage)
	assert.Equal(t, "sets/01099.yaml", second.Entries[len(second.Entries)-1].Key)
	assert.Empty(t, second.Next)

	// a smaller page, and every key once
	all := storetest.ListAll(t, store, listPrefix, 300)
	require.Len(t, all, keys)

	none, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "nothing/", Limit: 10})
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

	store := s3store.New(fac, connControl, bucket)
	assert.True(t, store.CanHead())

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: flagsFolder})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)

	got, err := store.Head(t.Context(), "flags/a.yaml")
	require.NoError(t, err)
	assert.Equal(t, page.Entries[0], got)

	_, err = store.Head(t.Context(), "flags/missing.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}

// With the delimiter the listing has the keys of the folder only, and the sub-folders are not listed or entered.
func TestS3Store_List_Delimiter(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "delimiter")

	for _, key := range []string{flagsTop, flagsA, flagsB, flagsC, flagsD} {
		srv.PutObject(t, bucket, key, []byte("x"))
	}

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}))

	store := s3store.New(fac, connControl, bucket)

	tests := []struct {
		name      string
		prefix    string
		delimiter string
		wantKeys  []string
	}{
		{name: "a folder", prefix: flagsFolder, delimiter: "/", wantKeys: []string{flagsA, flagsB}},
		{name: "the bucket root", delimiter: "/", wantKeys: []string{flagsTop}},
		{
			name: "no delimiter is recursive", prefix: flagsFolder,
			wantKeys: []string{flagsA, flagsB, flagsC, flagsD},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: tt.prefix, Delimiter: tt.delimiter})
			require.NoError(t, err)

			keys := make([]string, 0, len(page.Entries))
			for _, item := range page.Entries {
				keys = append(keys, item.Key)
			}

			assert.Equal(t, tt.wantKeys, keys)
		})
	}
}

// A missing bucket: a HEAD can only say not found (it has no body), a list names the bucket and is a store error.
func TestS3Store_MissingBucket(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: "no-such-bucket", PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}))

	store := s3store.New(fac, connControl, "no-such-bucket")

	_, err := store.Head(t.Context(), "flags/a.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: "flags/a.yaml", Limit: 1})
	require.Error(t, err)
	require.NotErrorIs(t, err, objectstore.ErrNotFound)

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
}
