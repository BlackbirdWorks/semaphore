package configmapstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func TestStore_List(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{"b.yaml": "b", "a.yaml": "a", "sub/c.yaml": "c", "bad//key": "x"})
	api.SetKey(nsName, cmName, "bin.dat", []byte{0xff})

	store := storeOn(t, srv.URL, nil)

	tests := []struct {
		name     string
		req      objectstore.ListRequest
		wantKeys []string
		wantNext string
		wantErr  error
	}{
		{
			name:     "every key, sorted, with the unreadable one left out",
			wantKeys: []string{"a.yaml", "b.yaml", "bin.dat", "sub/c.yaml"},
		},
		{name: "a prefix", req: objectstore.ListRequest{Prefix: "b"}, wantKeys: []string{"b.yaml", "bin.dat"}},
		{
			name:     "a delimiter keeps the folder",
			req:      objectstore.ListRequest{Delimiter: "/"},
			wantKeys: []string{"a.yaml", "b.yaml", "bin.dat"},
		},
		{
			name: "a page", req: objectstore.ListRequest{Limit: 2}, wantKeys: []string{"a.yaml", "b.yaml"},
			wantNext: "b.yaml",
		},
		{
			name:     "the page after a token",
			req:      objectstore.ListRequest{Limit: 2, Token: "b.yaml"},
			wantKeys: []string{"bin.dat", "sub/c.yaml"},
		},
		{name: "nothing under the prefix", req: objectstore.ListRequest{Prefix: "z"}, wantKeys: []string{}},
		{
			name:    "a prefix that is refused",
			req:     objectstore.ListRequest{Prefix: "/a"},
			wantErr: storekit.ErrCloudKeyRefused,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			page, err := store.List(t.Context(), tt.req)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			keys := make([]string, 0, len(page.Entries))
			for _, entry := range page.Entries {
				keys = append(keys, entry.Key)
				assert.Equal(t, clocktest.Instant(), entry.Modified)
				assert.NotEmpty(t, entry.Marker)
			}

			assert.Equal(t, tt.wantKeys, keys)
			assert.Equal(t, tt.wantNext, page.Next)
		})
	}
}

func TestStore_List_Failures(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	store := storeOn(t, srv.URL, nil)

	_, err := store.List(t.Context(), objectstore.ListRequest{})
	require.ErrorIs(t, err, objectstore.ErrNotFound, "no ConfigMap")

	_, err = store.Head(t.Context(), "../x")
	require.ErrorIs(t, err, storekit.ErrCloudKeyRefused)

	_, err = store.Head(t.Context(), keyFlags)
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

	entry, err := store.Head(t.Context(), keyFlags)
	require.NoError(t, err)
	assert.Equal(t, objectstore.ListEntry{
		Key: keyFlags, Marker: entry.Marker, Size: int64(len(bodyFlags)), Modified: clocktest.Instant(),
	}, entry)
	assert.True(t, store.CanHead())

	_, err = store.Head(t.Context(), "missing.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}
