//go:build unix

package filestore_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/filestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/zonetest"
)

const (
	listReal   = "real/a.yaml"
	listPrefix = "sets/"
	listFile   = "a.yaml"
	listA      = "sets/a.yaml"
)

func TestFileStore_List(t *testing.T) {
	t.Parallel()

	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.yaml"), []byte("x"), 0o600))

	tests := []struct {
		setup    func(t *testing.T, dir string)
		name     string
		prefix   string
		wantKeys []string
		limit    int
	}{
		{
			name: "every file below the directory of the prefix", prefix: listPrefix, limit: 10,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listA: "a", "sets/deep/b.yaml": "b", "other/c.yaml": "c"})
			},
			wantKeys: []string{listA, "sets/deep/b.yaml"},
		},
		{
			name: "a prefix that is not a directory name", prefix: "sets/a", limit: 10,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listA: "a", "sets/b.yaml": "b"})
			},
			wantKeys: []string{listA},
		},
		{
			name: "the whole root", prefix: "", limit: 10,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listFile: "a", "d/b.yaml": "b"})
			},
			wantKeys: []string{listFile, "d/b.yaml"},
		},
		{
			name: "a missing directory is an empty listing", prefix: "nothing/", limit: 10,
			setup: func(t *testing.T, _ string) { t.Helper() },
		},
		{
			name: "more files than a page holds: the pages together are all of them", prefix: "", limit: 1,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listFile: "a", "b.yaml": "b", "c.yaml": "c"})
			},
			wantKeys: []string{listFile, "b.yaml", "c.yaml"},
		},
		{
			name:   "a link to a file inside is listed, a link to a directory and a loop are not followed",
			prefix: "",
			limit:  10,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listReal: "a"})
				require.NoError(t, os.Symlink(listReal, filepath.Join(dir, "link.yaml")))
				require.NoError(t, os.Symlink("real", filepath.Join(dir, "dirlink")))
				require.NoError(t, os.Symlink(".", filepath.Join(dir, "loop")))
			},
			wantKeys: []string{"link.yaml", listReal},
		},
		{
			name: "a link out of the root is listed and refused by the read", prefix: "", limit: 10,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.Symlink(filepath.Join(outside, "secret.yaml"), filepath.Join(dir, "out.yaml")))
			},
			wantKeys: []string{"out.yaml"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			tt.setup(t, dir)

			store := newFileStoreAt(t, dir)

			keys := storetest.ListAll(t, store, tt.prefix, tt.limit)

			assert.ElementsMatch(t, tt.wantKeys, keys)
		})
	}
}

// The marker moves when a file changes, and the read of a link that leaves the root is refused.
func TestFileStore_List_Markers(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeTree(t, dir, map[string]string{listFile: "one"})

	store := newFileStoreAt(t, dir)
	req := objectstore.ListRequest{Limit: 10}

	page, err := store.List(t.Context(), req)
	require.NoError(t, err)

	before := page.Entries

	page, err = store.List(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, before, page.Entries)

	require.NoError(t, os.WriteFile(filepath.Join(dir, listFile), []byte("longer content"), 0o600))

	page, err = store.List(t.Context(), req)
	require.NoError(t, err)
	assert.NotEqual(t, before[0].Marker, page.Entries[0].Marker)

	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "x.yaml"), []byte("x"), 0o600))
	require.NoError(t, os.Symlink(filepath.Join(outside, "x.yaml"), filepath.Join(dir, "out.yaml")))

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "out.yaml", Limit: 10})
	require.ErrorIs(t, err, filestore.ErrOutsideRoot)
}

func TestFileStore_List_Cancelled(t *testing.T) {
	t.Parallel()

	store := newFileStoreAt(t, t.TempDir())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := store.List(ctx, objectstore.ListRequest{Limit: 1})
	require.ErrorIs(t, err, context.Canceled)
}

// Head describes one key as List does, with one stat; what List does not list is not found.
func TestFileStore_Head(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup   func(t *testing.T, dir string)
		wantErr error
		name    string
		key     string
	}{
		{
			name: "a file", key: listA,
			setup: func(t *testing.T, dir string) { t.Helper(); writeTree(t, dir, map[string]string{listA: "a"}) },
		},
		{
			name: "a link to a file", key: "link.yaml",
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listReal: "a"})
				require.NoError(t, os.Symlink(listReal, filepath.Join(dir, "link.yaml")))
			},
		},
		{
			name: "a link that does not resolve is described like the listing does", key: "dangling.yaml",
			setup: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.Symlink("nothing.yaml", filepath.Join(dir, "dangling.yaml")))
			},
		},
		{
			name: "a missing file", key: "nothing.yaml", wantErr: objectstore.ErrNotFound,
			setup: func(t *testing.T, _ string) { t.Helper() },
		},
		{
			name: "a directory", key: "sets", wantErr: objectstore.ErrNotFound,
			setup: func(t *testing.T, dir string) { t.Helper(); writeTree(t, dir, map[string]string{listA: "a"}) },
		},
		{
			name: "a link to a directory", key: "dirlink", wantErr: objectstore.ErrNotFound,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listA: "a"})
				require.NoError(t, os.Symlink("sets", filepath.Join(dir, "dirlink")))
			},
		},
		{
			name: "a key that leaves the root", key: "../x.yaml", wantErr: filestore.ErrKeyRefused,
			setup: func(t *testing.T, _ string) { t.Helper() },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			tt.setup(t, dir)

			store := newFileStoreAt(t, dir)
			assert.True(t, store.CanHead())

			got, err := store.Head(t.Context(), tt.key)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			// the entry is the one of the listing
			var want objectstore.ListEntry

			for _, item := range listEntries(t, store) {
				if item.Key == tt.key {
					want = item
				}
			}

			assert.Equal(t, want, got)
			assert.Equal(t, tt.key, got.Key)
		})
	}
}

func listEntries(t *testing.T, store objectstore.Lister) []objectstore.ListEntry {
	t.Helper()

	page, err := store.List(t.Context(), objectstore.ListRequest{Limit: 100})
	require.NoError(t, err)

	return page.Entries
}

func TestFileStore_Head_Cancelled(t *testing.T) {
	t.Parallel()

	store := newFileStoreAt(t, t.TempDir())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := store.Head(ctx, listA)
	require.ErrorIs(t, err, context.Canceled)
}

// A lister without a request for one key says so, and Head fails with the closed error.
func TestNoHead(t *testing.T) {
	t.Parallel()

	var none objectstore.NoHead

	assert.False(t, none.CanHead())

	_, err := none.Head(t.Context(), "k")
	require.ErrorIs(t, err, objectstore.ErrHeadUnsupported)
}

// flagsFolder is the folder of the delimiter tests.
const (
	flagsFolder = "flags/"
	flagsTop    = "top.yaml"
	flagsA      = "flags/a.yaml"
	flagsB      = "flags/b.yaml"
	flagsC      = "flags/sub/c.yaml"
	flagsD      = "flags/sub/deep/d.yaml"
)

// With the delimiter a listing keeps to the keys of the folder: the sub-folders are not entered.
func TestFileStore_List_Delimiter(t *testing.T) {
	t.Parallel()

	tree := map[string]string{
		flagsTop: "t", flagsA: "a", flagsB: "b", flagsC: "c", flagsD: "d",
		"flagsx/e.yaml": "e",
	}

	tests := []struct {
		name      string
		prefix    string
		delimiter string
		wantKeys  []string
	}{
		{name: "a folder", prefix: flagsFolder, delimiter: "/", wantKeys: []string{flagsA, flagsB}},
		{name: "the bucket root", prefix: "", delimiter: "/", wantKeys: []string{flagsTop}},
		{name: "a name prefix", prefix: "flags/a", delimiter: "/", wantKeys: []string{flagsA}},
		{
			name: "no delimiter is recursive", prefix: flagsFolder,
			wantKeys: []string{flagsA, flagsB, flagsC, flagsD},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			writeTree(t, dir, tree)

			page, err := newFileStoreAt(t, dir).List(
				t.Context(), objectstore.ListRequest{Prefix: tt.prefix, Delimiter: tt.delimiter},
			)
			require.NoError(t, err)

			keys := make([]string, 0, len(page.Entries))
			for _, item := range page.Entries {
				keys = append(keys, item.Key)
			}

			assert.Equal(t, tt.wantKeys, keys)
		})
	}
}

// The marker of a read is the marker that the listing gives for the file that was read, after each change.
func TestFileStore_Get_MarkerIsTheListingMarker(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store := newFileStoreAt(t, dir)

	for _, content := range []string{"alpha bytes", "longer beta bytes", "alpha bytes"} {
		writeTree(t, dir, map[string]string{listFile: content})

		page, err := store.List(t.Context(), objectstore.ListRequest{Limit: 10})
		require.NoError(t, err)
		require.Len(t, page.Entries, 1)

		obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: listFile, Limit: 100})
		require.NoError(t, err)
		assert.Equal(t, content, string(obj.Bytes))
		assert.NotEmpty(t, obj.Marker)
		assert.Equal(t, page.Entries[0].Marker, obj.Marker)
	}
}

// The modification time of an object is UTC, whatever the zone of the machine: it reaches the status of a flag set.
func TestFileStore_ModifiedIsUTC(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		dir := t.TempDir()
		writeTree(t, dir, map[string]string{fileA: helloBody})

		store := newFileStoreAt(t, dir)

		obj := mustGetFile(t, store, fileA, "")
		assert.Equal(t, time.UTC, obj.Modified.Location())

		entries := listEntries(t, store)
		require.NotEmpty(t, entries)

		for _, entry := range entries {
			assert.Equal(t, time.UTC, entry.Modified.Location(), entry.Key)
		}
	})
}
