//go:build unix

package manifestreader_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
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

			keys := listAll(t, store, tt.prefix, tt.limit)

			assert.ElementsMatch(t, tt.wantKeys, keys)
		})
	}
}

// listAll lists every page of a prefix, and checks that no page is longer than the limit and that the keys come sorted.
func listAll(t *testing.T, store manifestreader.Lister, prefix string, limit int) []string {
	t.Helper()

	var (
		keys  []string
		token string
	)

	for range 100 {
		page, err := store.List(t.Context(), manifestreader.ListRequest{Prefix: prefix, Token: token, Limit: limit})
		require.NoError(t, err)
		assert.LessOrEqual(t, len(page.Entries), limit)

		for _, entry := range page.Entries {
			keys = append(keys, entry.Key)
		}

		if page.Next == "" {
			require.True(t, slices.IsSorted(keys), "the keys of the pages are sorted")

			return keys
		}

		token = page.Next
	}

	require.FailNow(t, "the listing does not end")

	return nil
}

// The marker moves when a file changes, and the read of a link that leaves the root is refused.
func TestFileStore_List_Markers(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeTree(t, dir, map[string]string{listFile: "one"})

	store := newFileStoreAt(t, dir)
	req := manifestreader.ListRequest{Limit: 10}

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

	_, err = store.Get(t.Context(), manifestreader.GetRequest{Key: "out.yaml", Limit: 10})
	require.ErrorIs(t, err, manifestreader.ErrOutsideRoot)
}

func TestFileStore_List_Cancelled(t *testing.T) {
	t.Parallel()

	store := newFileStoreAt(t, t.TempDir())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := store.List(ctx, manifestreader.ListRequest{Limit: 1})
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
			name: "a missing file", key: "nothing.yaml", wantErr: manifestreader.ErrNotFound,
			setup: func(t *testing.T, _ string) { t.Helper() },
		},
		{
			name: "a directory", key: "sets", wantErr: manifestreader.ErrNotFound,
			setup: func(t *testing.T, dir string) { t.Helper(); writeTree(t, dir, map[string]string{listA: "a"}) },
		},
		{
			name: "a link to a directory", key: "dirlink", wantErr: manifestreader.ErrNotFound,
			setup: func(t *testing.T, dir string) {
				t.Helper()
				writeTree(t, dir, map[string]string{listA: "a"})
				require.NoError(t, os.Symlink("sets", filepath.Join(dir, "dirlink")))
			},
		},
		{
			name: "a key that leaves the root", key: "../x.yaml", wantErr: manifestreader.ErrKeyRefused,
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
			var want manifestreader.ListEntry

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

func listEntries(t *testing.T, store manifestreader.Lister) []manifestreader.ListEntry {
	t.Helper()

	page, err := store.List(t.Context(), manifestreader.ListRequest{Limit: 100})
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

	var none manifestreader.NoHead

	assert.False(t, none.CanHead())

	_, err := none.Head(t.Context(), "k")
	require.ErrorIs(t, err, manifestreader.ErrHeadUnsupported)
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
				t.Context(), manifestreader.ListRequest{Prefix: tt.prefix, Delimiter: tt.delimiter},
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
