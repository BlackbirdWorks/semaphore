package filestore_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

func TestStore_List_SkipsUnrelatedAndPaginatedDirs(t *testing.T) {
	t.Parallel()

	const (
		cursorA2 = "a/2.yaml"
		cursorA0 = "a-0"
		prodA    = "flags/prod/a"
	)

	dir := t.TempDir()
	writeTree(t, dir, map[string]string{
		"a/1.yaml":        "x: 1",
		cursorA2:          "x: 2",
		"b/1.yaml":        "x: 3",
		prodA:             "x: 4",
		"flags/staging/c": "x: 6",
		"flags/other/b":   "x: 5",
	})

	store := newFileStoreAt(t, dir)

	tests := []struct {
		name     string
		req      objectstore.ListRequest
		wantKeys []string
	}{
		{
			name:     "non-slash prefix matches only matching subtree",
			req:      objectstore.ListRequest{Prefix: "flags/prod"},
			wantKeys: []string{prodA},
		},
		{
			name:     "token skips earlier subtrees",
			req:      objectstore.ListRequest{Token: cursorA2},
			wantKeys: []string{"b/1.yaml", "flags/other/b", prodA, "flags/staging/c"},
		},
		{
			name:     "token in sibling dash prefix preserves slash child",
			req:      objectstore.ListRequest{Prefix: "a", Token: cursorA0},
			wantKeys: []string{"a/1.yaml", cursorA2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			page, err := store.List(context.Background(), tt.req)
			require.NoError(t, err)

			got := make([]string, 0, len(page.Entries))
			for _, ent := range page.Entries {
				got = append(got, ent.Key)
			}

			assert.Equal(t, tt.wantKeys, got)
		})
	}
}
