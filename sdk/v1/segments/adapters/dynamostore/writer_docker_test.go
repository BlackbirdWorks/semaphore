//go:build docker

package dynamostore_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamostore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	segSet     = "vip"
	segKeys    = "cats"
	memberKeep = "keep"
	other      = "other-writer"
)

var errCrash = errors.New("injected: the writer died")

// crashing fails the write of the metadata, as a writer that dies after its member writes and before its signal.
type crashing struct {
	store.Store

	fail bool
}

func (c *crashing) WriteMeta(ctx context.Context, key string, meta *store.MetaWrite) (int64, error) {
	if c.fail {
		return 0, errCrash
	}

	version, err := c.Store.WriteMeta(ctx, key, meta)
	if err != nil {
		return 0, fmt.Errorf("write meta: %w", err)
	}

	return version, nil
}

type rig struct {
	backend *dynamostore.Store
	crash   *crashing
	writer  *segments.Writer
}

func newRig(t *testing.T) *rig {
	t.Helper()

	srv := gopherstack.Connect(t)
	client, table := srv.CreateSegmentTable(t, "writer")

	backend, err := dynamostore.New(client, table, dynamostore.WithWait(immediate))
	require.NoError(t, err)

	crash := &crashing{Store: backend}

	writer, err := segments.New(crash, []segments.Definition{
		{Name: segSet, Mode: segments.ModeSnapshot, Layout: segments.LayoutSet},
		{Name: segKeys, Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
	}, segments.WithWait(immediate), segments.WithSwapShare(0))
	require.NoError(t, err)

	return &rig{backend: backend, crash: crash, writer: writer}
}

func refOf(name string) *store.Ref {
	layout := store.LayoutSet
	if name == segKeys {
		layout = store.LayoutKeys
	}

	return &store.Ref{Name: name, Layout: layout}
}

func (r *rig) members(t *testing.T, name string) []string {
	t.Helper()

	var out []string

	require.NoError(t, r.backend.Scan(t.Context(), refOf(name), func(ids []string) error {
		out = append(out, ids...)

		return nil
	}))

	return out
}

func (r *rig) version(t *testing.T, name string) (int64, string) {
	t.Helper()

	meta, _, err := r.backend.Meta(t.Context(), segments.MetaKey("", name))
	require.NoError(t, err)

	return meta.Version, meta.Pending
}

func TestWriter_changes(t *testing.T) {
	t.Parallel()

	for _, name := range []string{segSet, segKeys} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := newRig(t)
			ctx := t.Context()

			rep, err := env.writer.Add(ctx, name, []string{"a", "b", "c"})
			require.NoError(t, err)
			assert.Equal(t, int64(3), rep.Added)

			version, pending := env.version(t, name)
			assert.Equal(t, [2]any{int64(1), ""}, [2]any{version, pending})

			rep, err = env.writer.Add(ctx, name, []string{"a", "b"}) // no change: no signal, no mark
			require.NoError(t, err)
			assert.Equal(t, int64(0), rep.Added)

			version, pending = env.version(t, name)
			assert.Equal(t, [2]any{int64(1), ""}, [2]any{version, pending})

			rep, err = env.writer.Remove(ctx, name, []string{"a", "zz"})
			require.NoError(t, err)
			assert.Equal(t, int64(1), rep.Removed)

			rep, err = env.writer.Set(ctx, name, []string{"b", "d", "e"})
			require.NoError(t, err)
			assert.Equal(t, [2]int64{2, 1}, [2]int64{rep.Added, rep.Removed})
			assert.ElementsMatch(t, []string{"b", "d", "e"}, env.members(t, name))

			version, _ = env.version(t, name)
			assert.Equal(t, int64(3), version) // one signal for each changing call

			stat, err := env.writer.Stat(ctx, name)
			require.NoError(t, err)
			assert.Equal(t, int64(3), stat.Count)
		})
	}
}

func TestWriter_oversizeSetIsRefusedBeforeAnyWrite(t *testing.T) {
	t.Parallel()

	env := newRig(t)
	ids := make([]string, 0, 20_000)

	for i := range 20_000 {
		ids = append(ids, "member-with-a-long-enough-id-"+strconv.Itoa(i))
	}

	_, err := env.writer.Add(t.Context(), segSet, []string{memberKeep})
	require.NoError(t, err)

	_, err = env.writer.Add(t.Context(), segSet, ids)
	require.ErrorIs(t, err, dynamoproto.ErrSetTooLarge)
	assert.Equal(t, []string{memberKeep}, env.members(t, segSet))

	_, err = env.writer.Set(t.Context(), segSet, ids)
	require.ErrorIs(t, err, dynamoproto.ErrSetTooLarge)
	assert.Equal(t, []string{memberKeep}, env.members(t, segSet))

	version, _ := env.version(t, segSet)
	assert.Equal(t, int64(1), version) // the refused calls signalled nothing
}

func TestWriter_aLiveLockRefusesASecondWriter(t *testing.T) {
	t.Parallel()

	for _, name := range []string{segSet, segKeys} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := newRig(t)

			held, err := env.backend.Lock(t.Context(), refOf(name), other, segments.DefaultLockTTL)
			require.NoError(t, err)
			require.True(t, held)

			_, err = env.writer.Add(t.Context(), name, []string{"a"})
			require.ErrorIs(t, err, segments.ErrWriterRunning)
			assert.Empty(t, env.members(t, name))

			// another segment is never blocked
			sibling := segKeys
			if name == segKeys {
				sibling = segSet
			}

			_, err = env.writer.Add(t.Context(), sibling, []string{"a"})
			require.NoError(t, err)
		})
	}
}

func TestWriter_aCrashBeforeTheSignalIsRepairedByBump(t *testing.T) {
	t.Parallel()

	for _, name := range []string{segSet, segKeys} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := newRig(t)
			env.crash.fail = true

			_, err := env.writer.Add(t.Context(), name, []string{"a", "b"})
			require.Error(t, err)
			assert.ElementsMatch(t, []string{"a", "b"}, env.members(t, name)) // the members are in, the signal is not

			version, pending := env.version(t, name)
			assert.Equal(t, int64(0), version)
			assert.NotEmpty(t, pending) // the mark that the next call or Bump finds

			env.crash.fail = false

			_, err = env.writer.Bump(t.Context(), name)
			require.NoError(t, err)

			version, pending = env.version(t, name)
			assert.Equal(t, [2]any{int64(1), ""}, [2]any{version, pending})
		})
	}
}
