package segmenttest

import (
	"context"
	"fmt"
	"hash/fnv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// RunNoChange pins that a writer call that changes nothing leaves no pending mark and writes nothing to the metadata
// (not the version, not the member count, not the time of the last change) nor to the version key, on the layout of
// the store: the mark is set before the first write of a call, so it must be taken away again when the call found
// nothing to write. The record is first set to a time other than the clock of the writer, so that a rewrite of it by
// the call is seen, whatever the clock does.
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

			// the keys layout is for the lookup mode, which has no version key to compare: the metadata is what is pinned
			mode, versionKey := segments.ModeSnapshot, "contract:"+ref.Name+":version"
			if tt.layout == store.LayoutKeys {
				mode, versionKey = segments.ModeLookup, ""
			}

			writer, err := segments.New(backend, []segments.Definition{{
				Name: ref.Name, Mode: mode, Layout: tt.layout, VersionKey: versionKey,
			}})
			require.NoError(t, err)

			_, err = writer.Add(ctx, ref.Name, []string{"a"})
			require.NoError(t, err)

			first, err := writer.Stat(ctx, ref.Name)
			require.NoError(t, err)
			require.NotNil(t, first.Meta)

			// a record of another time: a call that rewrote it would show
			planted := clock.Now().Add(-time.Hour).UTC()
			_, err = backend.WriteMeta(ctx, segments.MetaKey("", ref.Name), &store.MetaWrite{
				UpdatedAt: planted, Layout: first.Meta.Layout, Mode: first.Meta.Mode,
				Members: first.Meta.Members, HasMembers: first.Meta.HasMembers,
			})
			require.NoError(t, err)

			before, err := writer.Stat(ctx, ref.Name)
			require.NoError(t, err)
			require.NotNil(t, before.Meta)
			require.True(t, before.Meta.UpdatedAt.Equal(planted), "the record is the planted one")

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
			assert.Equal(t, before.Meta.Members, after.Meta.Members, "the member count is not written")
			assert.True(t, after.Meta.UpdatedAt.Equal(planted), "the time of the last change is not written")
			assert.Equal(t, before.Count, after.Count, "the members are as they were")
			assert.Equal(t, before.Version, after.Version, "the version key is not written")
			assert.Equal(t, tt.layout == store.LayoutSet, after.HasVersion, "the version key is the one of a snapshot")
		})
	}
}

// Raw writes keys of the server behind a store as they are, to damage what the writer keeps: a test double of a
// record that another program, or a bug, left.
type Raw interface {
	// HSet sets a field of a hash.
	HSet(ctx context.Context, key, field, value string) error
	// Set sets a string key, replacing a key of any type.
	Set(ctx context.Context, key, value string) error
	// Get reads a string key.
	Get(ctx context.Context, key string) (value string, found bool, err error)
	// Del removes a key.
	Del(ctx context.Context, key string) error
	// PTTL reads the remaining life of a key in milliseconds: -2 for a key that does not exist, -1 for one without expiry.
	PTTL(ctx context.Context, key string) (int64, error)
}

// RunDamagedMeta pins what the writer does with a metadata record that was damaged on a real (or emulated) server: a
// version that is not a number is rewritten by one bump, which sends one signal and leaves a record that the next
// call reads; a key that holds a value that is not a hash is refused by every call with a typed error, nothing is
// written (not a member, not the version key, not the record), and the value is still there.
//
// A store whose records cannot hold a value of another type under the metadata key (DynamoDB: an item is a map of
// attributes) passes [WithoutWrongType].
func RunDamagedMeta(t *testing.T, newStore func(t *testing.T) (store.Store, Raw), opts ...DamagedOption) {
	t.Helper()

	var cfg damagedConfig

	for _, opt := range opts {
		opt(&cfg)
	}

	t.Run("a version that is not a number is repaired by one bump", func(t *testing.T) {
		t.Parallel()

		runBadVersion(t, newStore)
	})

	for _, long := range []string{"9007199254740993", "99999999999999999999"} {
		t.Run(
			"a version of more than 15 digits ("+long+") is damaged: one bump restarts the count",
			func(t *testing.T) {
				t.Parallel()

				runLongVersion(t, newStore, long)
			},
		)
	}

	if cfg.noWrongType {
		return
	}

	t.Run("a key of another type is refused with nothing written", func(t *testing.T) {
		t.Parallel()

		runWrongType(t, newStore)
	})
}

// DamagedOption changes what [RunDamagedMeta] asks of a store.
type DamagedOption func(*damagedConfig)

type damagedConfig struct{ noWrongType bool }

// WithoutWrongType leaves out the row of a metadata key that holds a value of another type: the store has no such
// state.
func WithoutWrongType() DamagedOption { return func(c *damagedConfig) { c.noWrongType = true } }

func runBadVersion(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, raw := newStore(t)
	writer, ref := damagedWriter(t, backend)
	ctx := t.Context()

	_, err := writer.Add(ctx, ref.Name, []string{"a"})
	require.NoError(t, err)
	require.NoError(t, raw.HSet(ctx, segments.MetaKey("", ref.Name), "version", "xx"))

	_, err = writer.Stat(ctx, ref.Name)
	require.ErrorIs(t, err, segments.ErrBadMeta)

	_, err = writer.Add(ctx, ref.Name, []string{"b"})
	require.ErrorIs(t, err, segments.ErrMetaUnreadable, "a change is refused before it writes")
	require.NotErrorIs(t, err, segments.ErrMetaNotWritten)

	signalled, _, err := raw.Get(ctx, damagedVersionKey(ref))
	require.NoError(t, err)

	_, err = writer.Bump(ctx, ref.Name)
	require.NoError(t, err)

	stat, err := writer.Stat(ctx, ref.Name)
	require.NoError(t, err)
	require.NotNil(t, stat.Meta)
	assert.Equal(t, int64(1), stat.Meta.Version, "the version that was not a number counts as zero")
	assert.Equal(t, int64(1), stat.Meta.Members)
	assert.NotEqual(t, signalled, stat.Version, "one signal")

	_, err = writer.Bump(ctx, ref.Name)
	require.NoError(t, err)

	again, err := writer.Stat(ctx, ref.Name)
	require.NoError(t, err)
	assert.Equal(
		t,
		stat.Meta.Version+1,
		again.Meta.Version,
		"the record is valid: the next bump counts it up by one",
	)

	_, err = writer.Add(ctx, ref.Name, []string{"b"})
	require.NoError(t, err)
}

// runLongVersion: a stored version above 2^53 is not exact in the Lua double of the server script, so it counts as
// damaged: the next write restarts the count at one and the report holds that version, not a rounded or negative one.
func runLongVersion(t *testing.T, newStore func(t *testing.T) (store.Store, Raw), long string) {
	t.Helper()

	backend, raw := newStore(t)
	writer, ref := damagedWriter(t, backend)
	ctx := t.Context()

	_, err := writer.Add(ctx, ref.Name, []string{"a"})
	require.NoError(t, err)
	require.NoError(t, raw.HSet(ctx, segments.MetaKey("", ref.Name), "version", long))

	_, err = writer.Bump(ctx, ref.Name)
	require.NoError(t, err)

	stat, err := writer.Stat(ctx, ref.Name)
	require.NoError(t, err)
	require.NotNil(t, stat.Meta)
	assert.Equal(t, int64(1), stat.Meta.Version, "the long version counts as zero")
}

func runWrongType(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, raw := newStore(t)
	writer, ref := damagedWriter(t, backend)
	ctx := t.Context()
	metaKey := segments.MetaKey("", ref.Name)

	_, err := writer.Add(ctx, ref.Name, []string{"a"})
	require.NoError(t, err)
	require.NoError(t, raw.Del(ctx, metaKey))
	require.NoError(t, raw.Set(ctx, metaKey, "not a hash"))

	signalled, _, err := raw.Get(ctx, damagedVersionKey(ref))
	require.NoError(t, err)

	calls := map[string]func() error{
		"bump": func() error {
			_, callErr := writer.Bump(ctx, ref.Name)

			return fmt.Errorf("call: %w", callErr)
		},
		"add": func() error {
			_, callErr := writer.Add(ctx, ref.Name, []string{"b"})

			return fmt.Errorf("call: %w", callErr)
		},
		"set": func() error {
			_, callErr := writer.Set(ctx, ref.Name, []string{"b"})

			return fmt.Errorf("call: %w", callErr)
		},
		"stat": func() error {
			_, callErr := writer.Stat(ctx, ref.Name)

			return fmt.Errorf("call: %w", callErr)
		},
	}

	for name, call := range calls {
		err = call()
		require.ErrorIs(t, err, segments.ErrMetaKeyType, name)
		require.NotErrorIs(t, err, segments.ErrMetaNotWritten, name)
		assert.Contains(t, err.Error(), metaKey, name)
	}

	value, _, err := raw.Get(ctx, metaKey)
	require.NoError(t, err)
	assert.Equal(t, "not a hash", value, "the value is untouched")

	version, _, err := raw.Get(ctx, damagedVersionKey(ref))
	require.NoError(t, err)
	assert.Equal(t, signalled, version, "the version key is not written")

	members := 0

	for _, memberErr := range writer.Members(ctx, ref.Name) {
		require.NoError(t, memberErr)

		members++
	}

	assert.Equal(t, 1, members, "no member was written")

	// the operator removes the key by hand: the next bump writes a record
	require.NoError(t, raw.Del(ctx, metaKey))

	_, err = writer.Bump(ctx, ref.Name)
	require.NoError(t, err)
}

func damagedWriter(t *testing.T, backend store.Store) (*segments.Writer, *store.Ref) {
	t.Helper()

	ref := refOf(t, store.LayoutSet)

	writer, err := segments.New(backend, []segments.Definition{{
		Name: ref.Name, Mode: segments.ModeSnapshot, Layout: store.LayoutSet, VersionKey: damagedVersionKey(ref),
	}})
	require.NoError(t, err)

	return writer, ref
}

func damagedVersionKey(ref *store.Ref) string { return "contract:" + ref.Name + ":version" }

// refOf names a segment of its own for a row, so that rows share one server: the name is made of the name of the test.
func refOf(t *testing.T, layout store.Layout) *store.Ref {
	t.Helper()

	sum := fnv.New64a()
	_, err := sum.Write([]byte(t.Name()))
	require.NoError(t, err)

	return &store.Ref{Name: fmt.Sprintf("contract-%x", sum.Sum64()), Layout: layout}
}
