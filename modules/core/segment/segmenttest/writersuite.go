package segmenttest

import (
	"fmt"
	"hash/fnv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// RunNoChange pins that a writer call that changes nothing leaves no pending mark and raises neither the version of the
// metadata nor the version key, on the layout of the store: the mark is set before the first write of a call, so it
// must be taken away again when the call found nothing to write.
func RunNoChange(t *testing.T, newStore func(t *testing.T) store.Store) {
	t.Helper()

	tests := []struct {
		name   string
		layout store.Layout
		remove bool
	}{
		{name: "add of a member that is there, set layout", layout: store.LayoutSet},
		{name: "remove of an id that is no member, set layout", layout: store.LayoutSet, remove: true},
		{name: "add of a member that is there, keys layout", layout: store.LayoutKeys},
		{name: "remove of an id that is no member, keys layout", layout: store.LayoutKeys, remove: true},
	}

	for _, tt := range tests {
		t.Run("a call that changes nothing leaves no mark: "+tt.name, func(t *testing.T) {
			t.Parallel()

			backend := newStore(t)
			ctx := t.Context()
			ref := refOf(t, tt.layout)

			mode := segments.ModeSnapshot
			if tt.layout == store.LayoutKeys {
				mode = segments.ModeLookup // the keys layout is for the lookup mode
			}

			writer, err := segments.New(backend, []segments.Definition{{
				Name: ref.Name, Mode: mode, Layout: tt.layout,
				VersionKey: "contract:" + ref.Name + ":version",
			}})
			require.NoError(t, err)

			_, err = writer.Add(ctx, ref.Name, []string{"a"})
			require.NoError(t, err)

			before, err := writer.Stat(ctx, ref.Name)
			require.NoError(t, err)
			require.NotNil(t, before.Meta)

			call := writer.Add
			id := "a"

			if tt.remove {
				call, id = writer.Remove, "missing"
			}

			rep, err := call(ctx, ref.Name, []string{id})
			require.NoError(t, err)
			assert.Equal(t, int64(0), rep.Added+rep.Removed)

			after, err := writer.Stat(ctx, ref.Name)
			require.NoError(t, err)
			require.NotNil(t, after.Meta)
			assert.Empty(t, after.Meta.Pending, "no mark is left")
			assert.Equal(t, before.Meta.Version, after.Meta.Version, "the version of the metadata is not raised")
			assert.Equal(t, before.Version, after.Version, "the version key is not written")
		})
	}
}

// refOf names a segment of its own for a row, so that rows share one server: the name is made of the name of the test.
func refOf(t *testing.T, layout store.Layout) *store.Ref {
	t.Helper()

	sum := fnv.New64a()
	_, err := sum.Write([]byte(t.Name()))
	require.NoError(t, err)

	return &store.Ref{Name: fmt.Sprintf("nochange-%x", sum.Sum64()), Layout: layout}
}
