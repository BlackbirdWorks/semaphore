package segments_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	sharedKey  = "shared:key"
	pendingKey = "pending"
	versionID  = "version"
)

func seedMeta(t *testing.T, mem *segmentstest.Memory, members int64) {
	t.Helper()

	_, err := mem.WriteMeta(t.Context(), vipMeta, &store.MetaWrite{
		UpdatedAt: clock.Now().UTC(), Layout: store.LayoutSet, Mode: modeSnapshot, Members: members, HasMembers: true,
	})
	require.NoError(t, err)
}

func countCalls(mem *segmentstest.Memory, from int, call string) int {
	total := 0

	for _, got := range mem.Calls()[from:] {
		if got == call {
			total++
		}
	}

	return total
}

// TestWriter_Set_diesBeforeSignal pins the durable pending mark: a writer that applied an equal-size change and never
// told the relays (its process died: here, the signal failed and a new writer takes over) leaves the mark in the
// store, so the same list from a new writer announces exactly once.
func TestWriter_Set_diesBeforeSignal(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b")
	seedMeta(t, mem, 2)

	mem.FailFrom("ANNOUNCE", 1)
	mem.FailFrom("WRITEMETA", 1)

	_, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(t.Context(), segVIP, []string{"a", "c"})
	require.ErrorIs(t, err, segments.ErrNotAnnounced)
	assert.Equal(t, []string{"a", "c"}, mem.Members(ref))
	assert.NotEmpty(t, mem.Hash(vipMeta)[pendingKey])
	assert.Equal(t, "1", mem.Hash(vipMeta)[versionID])

	mem.Heal("ANNOUNCE")
	mem.Heal("WRITEMETA")

	before := len(mem.Calls())
	next := newWriter(t, mem, segments.WithSwapShare(0)) // a new process: it remembers nothing

	rep, err := next.Set(t.Context(), segVIP, []string{"c", "a"})
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Version)
	assert.Equal(t, int64(2), rep.MetaVersion)
	assert.Equal(t, 1, countCalls(mem, before, announceVIP))
	assert.NotContains(t, mem.Hash(vipMeta), pendingKey)

	again, err := next.Set(t.Context(), segVIP, []string{"a", "c"})
	require.NoError(t, err)
	assert.Equal(t, [2]any{"", int64(0)}, [2]any{again.Version, again.MetaVersion})
	assert.Equal(t, 1, countCalls(mem, before, announceVIP))
}

// TestWriter_Bump_keepsNewerPending pins that a signal clears only the mark that it saw: a change that marks the
// segment while a Bump is between its read and its write keeps its mark, and the next call announces it.
func TestWriter_Bump_keepsNewerPending(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b")
	seedMeta(t, mem, 2)

	first := newWriter(t, mem, segments.WithSwapShare(0))
	second := newWriter(t, mem, segments.WithSwapShare(0))

	mem.Fail("WRITEMETA", 1)

	_, err := first.Set(t.Context(), segVIP, []string{"a", "c"})
	require.ErrorIs(t, err, segments.ErrMetaNotWritten)

	older := mem.Hash(vipMeta)[pendingKey]
	require.NotEmpty(t, older)

	var concurrent error

	mem.AfterCall("META", func() { // the Bump has read the older mark: a change marks the segment and fails to signal
		mem.AfterCall("META", nil)
		mem.Fail("WRITEMETA", 1)

		_, concurrent = second.Set(context.Background(), segVIP, []string{"a", "d"})
	})

	_, err = first.Bump(t.Context(), segVIP)
	require.NoError(t, err)
	require.ErrorIs(t, concurrent, segments.ErrMetaNotWritten)

	newer := mem.Hash(vipMeta)[pendingKey]
	assert.NotEmpty(t, newer)
	assert.NotEqual(t, older, newer)

	rep, err := first.Set(t.Context(), segVIP, []string{"d", "a"})
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Version)
	assert.NotContains(t, mem.Hash(vipMeta), pendingKey)
}

func TestWriter_Add_nothingNewDropsMark(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segVIP), "a")
	seedMeta(t, mem, 1)

	rep, err := newWriter(t, mem).Add(t.Context(), segVIP, []string{"a"})
	require.NoError(t, err)
	assert.Equal(t, [2]any{"", int64(0)}, [2]any{rep.Version, rep.MetaVersion})
	assert.NotContains(t, mem.Hash(vipMeta), pendingKey)
	assert.Equal(t, 1, countCalls(mem, 0, "CLEARPENDING "+vipMeta))
}

func TestWriter_Set_markFails(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a")
	mem.FailFrom("SETPENDING", 1)

	_, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(t.Context(), segVIP, []string{"a", "b"})
	require.ErrorIs(t, err, segments.ErrMetaNotWritten)
	assert.Equal(t, []string{"a"}, mem.Members(ref)) // nothing was written without the mark
}

// TestNew_keyCollisions pins that two keys of one definition or of two definitions never meet.
func TestNew_keyCollisions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantText string
		defs     []segments.Definition
		wantErr  bool
	}{
		{
			name: "a member key that is the version key of another",
			defs: []segments.Definition{{Name: "a", Key: sharedKey}, {Name: "b", VersionKey: sharedKey}}, wantErr: true,
			wantText: "the version key of segment b meets the member key of segment a",
		},
		{
			name: "a version key that is its own member key",
			defs: []segments.Definition{{Name: "a", Key: sharedKey, VersionKey: sharedKey}}, wantErr: true,
			wantText: "the member key of segment a meets the version key of segment a",
		},
		{
			name:    "two segments with one version key",
			defs:    []segments.Definition{{Name: "a", VersionKey: sharedKey}, {Name: "b", VersionKey: sharedKey}},
			wantErr: true, wantText: "the version key of segment b meets the version key of segment a",
		},
		{
			name: "a member key that is the metadata key of another",
			defs: []segments.Definition{{Name: "a"}, {Name: "b", Key: "semaphore:segment:{a}:meta"}}, wantErr: true,
			wantText: "the member key of segment b meets the metadata key of segment a",
		},
		{
			name: "a member key that is its own metadata key",
			defs: []segments.Definition{{Name: "a", Key: "semaphore:segment:{a}:meta"}}, wantErr: true,
			wantText: "the member key of segment a meets the metadata key of segment a",
		},
		{
			name: "a member key that is the lock key of another",
			defs: []segments.Definition{{Name: "a", Key: "x"}, {Name: "b", Key: "{x}:import:lock"}}, wantErr: true,
			wantText: "the member key of segment b meets the lock key of segment a",
		},
		{
			name: "a version key under the prefix of a keys layout segment",
			defs: []segments.Definition{
				{Name: "a", Key: "p:", Layout: segments.LayoutKeys, Mode: segments.ModeLookup},
				{Name: "b", VersionKey: "p:version"},
			},
			wantErr:  true,
			wantText: "the version key of segment b meets the member key prefix of segment a",
		},
		{
			name: "distinct keys",
			defs: []segments.Definition{
				{Name: "a", Key: "k1", VersionKey: "v1"}, {Name: "b", Key: "k2", VersionKey: "v2"},
			},
		},
		{
			name: "a keys layout segment keeps its control keys under its own prefix",
			defs: []segments.Definition{
				{
					Name: "a", Key: "p:{a}:", Layout: segments.LayoutKeys, Mode: segments.ModeLookup,
					VersionKey: "p:{a}:version",
				},
				{Name: "b", Key: "q:", VersionKey: "q-version"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := segments.New(segmentstest.NewMemory(), tt.defs)
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, segments.ErrKeyOverlap)
			assert.Contains(t, err.Error(), tt.wantText)
		})
	}
}

// TestWriter_reservedMembers pins that an id that would be a key of the writer's own (lock, import, metadata or
// version key) is rejected before any command, for Add and Remove, and counted.
func TestWriter_reservedMembers(t *testing.T) {
	t.Parallel()

	const prefix = "{cats}:"

	tests := []struct {
		name        string
		id          string
		opts        []segments.Option
		wantInvalid int64
		wantAdded   int64
	}{
		{name: "the lock key", id: ":import:lock", wantInvalid: 1},
		{name: "an import key", id: ":import:last", wantInvalid: 1},
		{name: "a staging key", id: ":import:abc:new", wantInvalid: 1},
		{name: "the metadata key", id: "meta", wantInvalid: 1},
		{name: "the version key", id: versionID, wantInvalid: 1},
		{
			name: "the metadata key under a custom prefix", id: "meta", wantInvalid: 1,
			opts: []segments.Option{segments.WithKeyPrefix("pfx:")},
		},
		{name: "a member that looks alike", id: "import:lock", wantAdded: 1},
		{name: "an ordinary member", id: "alice", wantAdded: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key := "semaphore:segment:" + prefix
			if len(tt.opts) > 0 {
				key = "pfx:" + prefix
			}

			defs := []segments.Definition{{
				Name: "cats", Key: key, Mode: segments.ModeLookup, Layout: segments.LayoutKeys,
				VersionKey: key + versionID,
			}}

			for _, remove := range []bool{false, true} {
				mem := segmentstest.NewMemory()

				writer, err := segments.New(mem, defs, append(tt.opts, segments.WithWait(instant))...)
				require.NoError(t, err)

				var rep *segments.Report

				if remove {
					rep, err = writer.Remove(t.Context(), "cats", []string{tt.id})
				} else {
					rep, err = writer.Add(t.Context(), "cats", []string{tt.id})
				}

				require.NoError(t, err)
				assert.Equal(t, tt.wantInvalid, rep.Rejected.Invalid)
				assert.Equal(t, int64(1), tt.wantInvalid+rep.Accepted)

				if !remove {
					assert.Equal(t, tt.wantAdded, rep.Added)
				}

				if tt.wantInvalid > 0 {
					assert.Equal(t, 0, countCalls(mem, 0, "APPLY cats"))

					found, containsErr := writer.Contains(t.Context(), "cats", tt.id)
					require.NoError(t, containsErr)
					assert.Equal(t, []bool{false}, found)
				}
			}
		})
	}
}
