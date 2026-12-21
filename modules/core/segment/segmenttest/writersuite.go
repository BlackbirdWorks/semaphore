package segmenttest

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// runNoLayout: a record with a version and a time but no layout and mode (left by a writer of an older release, or
// by hand) is refused by a change like any damaged record, and one bump writes it whole.
// storedVersion is the version that the damaged record of [runNoLayout] holds.
const storedVersion = 3

// errNoAnswer is the failure of a call that got no answer (the network).
var errNoAnswer = errors.New("no answer from the store")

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
	// PTTLs reads the remaining life of several keys in ONE transaction of the server, so that every reading is taken
	// against the same instant of the server's clock: a step of that clock moves them all the same way and cancels in
	// a difference between two of them.
	PTTLs(ctx context.Context, keys ...string) ([]int64, error)
}

// DamagedOption changes what [RunDamagedMeta] asks of a store.
type DamagedOption func(*damagedConfig)

type damagedConfig struct{ noWrongType bool }

// replaceDown is a store whose swap can be made to fail with no answer, before anything was sent.
type replaceDown struct {
	store.Store

	down atomic.Bool
}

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
			require.True(t, first.HasMeta)

			// a record of another time: a call that rewrote it would show
			planted := clock.Now().Add(-time.Hour).UTC()
			plant(ctx, t, backend, ref, &store.MetaWrite{
				UpdatedAt: planted, Layout: first.Meta.Layout, Mode: first.Meta.Mode,
				Members: first.Meta.Members, HasMembers: first.Meta.HasMembers,
			})

			before, err := writer.Stat(ctx, ref.Name)
			require.NoError(t, err)
			require.True(t, before.HasMeta)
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
			require.True(t, after.HasMeta)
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

	t.Run("a first write that lost its lock leaves a record that the next write reads", func(t *testing.T) {
		t.Parallel()

		runLostFirstWrite(t, newStore)
	})

	t.Run("a swap that gets no answer, and sent nothing, writes nothing and leaves the mark", func(t *testing.T) {
		t.Parallel()

		runSwapNoAnswer(t, newStore)
	})

	if cfg.noWrongType {
		return
	}

	t.Run("a record without layout and mode is repaired by one bump", func(t *testing.T) {
		t.Parallel()

		runNoLayout(t, newStore)
	})

	t.Run("a key of another type is refused with nothing written", func(t *testing.T) {
		t.Parallel()

		runWrongType(t, newStore)
	})
}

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
	require.NoError(t, raw.HSet(ctx, redisproto.MetaKey("", ref.Name), "version", "xx"))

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
	require.True(t, stat.HasMeta)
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
	require.NoError(t, raw.HSet(ctx, redisproto.MetaKey("", ref.Name), "version", long))

	_, err = writer.Bump(ctx, ref.Name)
	require.NoError(t, err)

	stat, err := writer.Stat(ctx, ref.Name)
	require.NoError(t, err)
	require.True(t, stat.HasMeta)
	assert.Equal(t, int64(1), stat.Meta.Version, "the long version counts as zero")
}

// plant writes a record as a writer that holds the lock does, and gives the lock back.
func plant(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref, write *store.MetaWrite) {
	t.Helper()

	const token, life = "plant-token", time.Minute

	own := *ref // the key of the segment as the writer derives it
	if own.Key == "" {
		own.Key = redisproto.DefaultKey("", ref.Name, segment.Layout(ref.Layout))
	}

	ref = &own

	held, err := backend.Lock(ctx, ref, token, life)
	require.NoError(t, err)
	require.True(t, held)

	_, err = backend.WriteMeta(
		ctx,
		&store.Lease{Ref: ref, Token: token, TTL: life},
		redisproto.MetaKey("", ref.Name),
		write,
	)
	require.NoError(t, err)
	require.NoError(t, backend.Unlock(ctx, ref, token))
}

// runLostFirstWrite: the signal of a first-ever write whose lock ended is a version-only write on a record that does
// not exist. It must leave a record that decodes, so the next call of any writer goes through.
func runLostFirstWrite(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, _ := newStore(t)
	writer, ref := damagedWriter(t, backend)
	ctx := t.Context()

	plant(ctx, t, backend, ref, &store.MetaWrite{
		UpdatedAt: time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC), Layout: ref.Layout, Mode: "snapshot",
		VersionOnly: true,
	})

	stat, err := writer.Stat(ctx, ref.Name)
	require.NoError(t, err, "the relay's decoder reads the record")
	require.True(t, stat.HasMeta)
	assert.Equal(t, int64(1), stat.Meta.Version)

	const wantVersion = 2 // the version-only write counted one, this write counts the second

	_, err = writer.Set(ctx, ref.Name, []string{"a", "b"})
	require.NoError(t, err, "the next write goes through")

	stat, err = writer.Stat(ctx, ref.Name)
	require.NoError(t, err)
	require.True(t, stat.HasMeta)
	assert.Equal(t, [2]any{int64(wantVersion), int64(wantVersion)}, [2]any{stat.Meta.Version, stat.Meta.Members})
}

func (r *replaceDown) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) (int64, error) {
	if r.down.Load() {
		return 0, errNoAnswer
	}

	writes, err := r.Store.Replace(ctx, ref, rep)
	if err != nil {
		return writes, fmt.Errorf("replace: %w", err)
	}

	return writes, nil
}

// runSwapNoAnswer: a writer whose swap gets no answer and sent nothing writes no member, leaves the pending mark it
// set, returns the error as it is (nothing landed, so no ErrPartial and no ErrLockLost), and releases the lock by
// token, so the next call goes through and ends the mark.
func runSwapNoAnswer(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, _ := newStore(t)
	wrapped := &replaceDown{Store: backend}
	writer, ref := damagedWriter(t, wrapped)
	ctx := t.Context()
	metaKey := redisproto.MetaKey("", ref.Name)

	before := []string{"a", "b"}

	_, err := writer.Set(ctx, ref.Name, before)
	require.NoError(t, err)

	wrapped.down.Store(true)

	_, err = writer.Set(ctx, ref.Name, []string{"c", "d"})
	require.ErrorIs(t, err, errNoAnswer)
	require.NotErrorIs(t, err, segments.ErrLockLost)
	require.NotErrorIs(t, err, segments.ErrPartial)

	got, ok, err := backend.Meta(ctx, metaKey)
	require.NoError(t, err)
	require.True(t, ok)
	assert.NotEmpty(t, got.Pending, "the mark stays for the next writer")

	members := 0

	for id, memberErr := range writer.Members(ctx, ref.Name) {
		require.NoError(t, memberErr)
		assert.Contains(t, before, id)

		members++
	}

	assert.Equal(t, len(before), members, "nothing was written")

	wrapped.down.Store(false)

	_, err = writer.Set(ctx, ref.Name, []string{"c", "d"})
	require.NoError(t, err, "the lock was released by token")

	got, _, err = backend.Meta(ctx, metaKey)
	require.NoError(t, err)
	assert.Empty(t, got.Pending)
}

func runNoLayout(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, raw := newStore(t)
	writer, ref := damagedWriter(t, backend)
	ctx := t.Context()
	metaKey := redisproto.MetaKey("", ref.Name)

	require.NoError(t, raw.HSet(ctx, metaKey, "version", strconv.Itoa(storedVersion)))
	require.NoError(t, raw.HSet(ctx, metaKey, "updatedAt", "2026-12-09T10:00:00Z"))

	_, err := writer.Stat(ctx, ref.Name)
	require.ErrorIs(t, err, segments.ErrBadMeta)

	_, err = writer.Set(ctx, ref.Name, []string{"a"})
	require.ErrorIs(t, err, segments.ErrMetaUnreadable, "a change is refused before it writes")

	_, err = writer.Bump(ctx, ref.Name)
	require.NoError(t, err)

	stat, err := writer.Stat(ctx, ref.Name)
	require.NoError(t, err)
	require.True(t, stat.HasMeta)
	assert.Equal(t, int64(storedVersion+1), stat.Meta.Version, "the bump counted on from the stored version")

	_, err = writer.Set(ctx, ref.Name, []string{"a"})
	require.NoError(t, err)
}

func runWrongType(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, raw := newStore(t)
	writer, ref := damagedWriter(t, backend)
	ctx := t.Context()
	metaKey := redisproto.MetaKey("", ref.Name)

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
