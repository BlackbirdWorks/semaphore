package segments_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const oldID = "old"

// storeDump is everything that a segment leaves in the store.
type storeDump struct {
	hash    map[string]string
	version string
	members []string
	held    bool
}

func dumpOf(mem *segmentstest.Memory, name string) storeDump {
	version := mem.Version(versionKeyOf(name))
	if version != "" {
		version = "written" // the value carries the time and a random suffix
	}

	hash := mem.Hash(metaKeyOf(name))
	delete(hash, "epoch") // random

	return storeDump{
		members: mem.Members(
			refOf(name),
		),
		hash:    hash,
		version: version,
		held:    mem.Held(refOf(name)),
	}
}

// TestWriter_Diff_matchesSet: a diff applied leaves the same state as Set, for every layout and mode, and the diff
// itself writes nothing.
func TestWriter_Diff_matchesSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		wantMode    segments.Mode
		wantLayout  segments.Layout
		seed        []string
		input       []string
		wantAdds    []string
		wantRemoves []string
		wantAdded   int64
		wantRemoved int64
		wantSame    int64
		wantEmpty   bool
	}{
		{
			name:    "snapshot set, small change",
			segment: segVIP,
			seed:    []string{"a", "b", "c", "d", "e", "f", "g"},
			input: []string{
				"b",
				"c",
				"d",
				"e",
				"f",
				"g",
				"z",
				"b",
			},
			wantAdds:    []string{"z"},
			wantRemoves: []string{"a"},
			wantAdded:   1,
			wantRemoved: 1,
			wantSame:    6,
			wantMode:    segments.ModeSnapshot,
			wantLayout:  segments.LayoutSet,
		},
		{
			name: "snapshot set, swap", segment: segVIP, seed: []string{"a", "b"}, input: []string{"x", "y", "b"},
			wantAdds: []string{"x", "y"}, wantRemoves: []string{"a"}, wantAdded: 2, wantRemoved: 1, wantSame: 1,
			wantMode: segments.ModeSnapshot, wantLayout: segments.LayoutSet,
		},
		{
			name:        "lookup set",
			segment:     segPlain,
			seed:        []string{"a", "b", "c", "d"},
			input:       []string{"a", "b", "c", "q"},
			wantAdds:    []string{"q"},
			wantRemoves: []string{"d"},
			wantAdded:   1,
			wantRemoved: 1,
			wantSame:    3,
			wantMode:    segments.ModeLookup,
			wantLayout:  segments.LayoutSet,
		},
		{
			name: "lookup keys", segment: segCats, seed: []string{"a", "b", "c"}, input: []string{"c", "d", "e"},
			wantAdds: []string{"d", "e"}, wantRemoves: []string{"a", "b"}, wantAdded: 2, wantRemoved: 2, wantSame: 1,
			wantMode: segments.ModeLookup, wantLayout: segments.LayoutKeys,
		},
		{
			name: "nothing to do", segment: segPlain, seed: []string{"a", "b"}, input: []string{"b", "a"},
			wantAdded: 0, wantRemoved: 0, wantSame: 2, wantEmpty: true, wantMode: segments.ModeLookup,
			wantLayout: segments.LayoutSet,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			viaSet, viaDiff := segmentstest.NewMemory(), segmentstest.NewMemory()
			viaSet.Seed(refOf(tt.segment), tt.seed...)
			viaDiff.Seed(refOf(tt.segment), tt.seed...)

			want, err := newWriter(t, viaSet).Set(instantCtx(t), tt.segment, tt.input)
			require.NoError(t, err)

			diff, err := newWriter(t, viaDiff).Diff(instantCtx(t), tt.segment, tt.input)
			require.NoError(t, err)

			assert.Empty(t, writeCalls(viaDiff), "a diff writes nothing")
			assert.NotContains(t, viaDiff.Calls(), "LOCK "+tt.segment, "a diff takes no lock")
			assert.Equal(t, tt.seed, viaDiff.Members(refOf(tt.segment)))
			assert.Equal(
				t,
				storeDump{members: slices.Sorted(slices.Values(tt.seed)), hash: map[string]string{}},
				dumpOf(viaDiff, tt.segment),
			)

			assert.Equal(t, tt.segment, diff.Segment())
			assert.Equal(t, tt.wantMode, diff.Mode())
			assert.Equal(t, tt.wantLayout, diff.Layout())
			assert.Equal(t, [4]any{tt.wantAdded, tt.wantRemoved, tt.wantSame, tt.wantEmpty},
				[4]any{diff.Added(), diff.Removed(), diff.Unchanged(), diff.Empty()})
			assert.Equal(t, tt.wantAdds, slices.Collect(diff.Adds()))
			assert.Equal(t, tt.wantRemoves, slices.Collect(diff.Removes()))

			got, err := diff.Apply(instantCtx(t))
			require.NoError(t, err)

			assert.Equal(t, want.Announced == "", got.Announced == "")

			got.Announced, want.Announced, got.MetaEpoch, want.MetaEpoch = "", "", "", "" // random

			assert.Equal(t, want, got)
			assert.Equal(t, dumpOf(viaSet, tt.segment), dumpOf(viaDiff, tt.segment))
		})
	}
}

// dropMembers removes members from a segment as another writer would, under its own lock and without any metadata.
func dropMembers(t *testing.T, mem *segmentstest.Memory, ref *store.Ref, ids ...string) {
	t.Helper()

	const owner = "other-writer"

	held, err := mem.Lock(instantCtx(t), ref, owner, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, held, err = mem.Apply(instantCtx(t), ref, &store.Change{
		Token: owner, Batches: [][]string{ids}, TTL: time.Minute, Remove: true,
	})
	require.NoError(t, err)
	require.True(t, held)
	require.NoError(t, mem.Unlock(instantCtx(t), ref, owner))
}

// TestDiff_Apply_refusesStale: a segment whose members changed after the diff was computed is refused, nothing is
// written, and the lock is given back. A change of the metadata alone is not a change of the members: Apply goes on.
// The store holds "a" and "gone", and the input is "a" and "b": the diff adds "b" and removes "gone".
func TestDiff_Apply_refusesStale(t *testing.T) {
	t.Parallel()

	type row struct {
		want    error    // nil: the diff is still good
		add     []string // members that another writer adds
		drop    []string // members that another writer removes
		name    string
		segment string
		input   []string
		bump    bool // another writer announces, with no change of the members
	}

	segmentsUnderTest := []struct{ name, segment string }{
		{"set layout, lookup", segPlain},
		{"set layout, snapshot", segVIP},
		{"keys layout, lookup", segCats},
	}

	const gone = "gone"

	tests := make([]row, 0, 3+5*len(segmentsUnderTest))
	tests = append(tests, []row{
		{
			name: "a member was added by another writer", segment: segPlain, input: []string{"a", "b"},
			add: []string{"x"}, want: segments.ErrStale,
		},
		{
			name: "an id of the input arrived in the store", segment: segVIP, input: []string{"a", "b", "n"},
			add: []string{"n"}, want: segments.ErrStale,
		},
		{
			name: "keys layout, one more key", segment: segCats, input: []string{"a", "b"},
			add: []string{"y"}, want: segments.ErrStale,
		},
	}...)

	for _, seg := range segmentsUnderTest {
		input := []string{"a", "b"}

		tests = append(tests,
			row{
				name: seg.name + ": a member that the diff would remove was removed", segment: seg.segment,
				input: input, drop: []string{gone}, want: segments.ErrStale,
			},
			row{
				name: seg.name + ": a member that the diff keeps was removed", segment: seg.segment,
				input: input, drop: []string{"a"}, want: segments.ErrStale,
			},
			row{
				name: seg.name + ": the segment was emptied", segment: seg.segment,
				input: input, drop: []string{"a", gone}, want: segments.ErrStale,
			},
			row{
				name: seg.name + ": one removed and one added, the same count", segment: seg.segment,
				input: input, drop: []string{gone}, add: []string{"x"}, want: segments.ErrStale,
			},
			row{
				name: seg.name + ": a bump of the metadata alone is not stale", segment: seg.segment,
				input: input, bump: true,
			},
		)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(tt.segment)
			mem.Seed(ref, "a", "gone")

			writer := newWriter(t, mem)

			diff, err := writer.Diff(instantCtx(t), tt.segment, tt.input)
			require.NoError(t, err)

			mem.Seed(ref, tt.add...)

			if len(tt.drop) > 0 {
				dropMembers(t, mem, ref, tt.drop...)
			}

			if tt.bump {
				_, err = writer.Bump(instantCtx(t), tt.segment)
				require.NoError(t, err)
			}

			before := dumpOf(mem, tt.segment)
			callsBefore := len(mem.Calls())

			rep, err := diff.Apply(instantCtx(t))

			if tt.want == nil {
				require.NoError(t, err)
				assert.Equal(t, slices.Sorted(slices.Values(tt.input)), mem.Members(ref))
				assert.False(t, mem.Held(ref))

				return
			}

			require.ErrorIs(t, err, tt.want)
			assert.NotNil(t, rep)
			assert.Equal(t, before, dumpOf(mem, tt.segment), "the store is unchanged")
			assert.False(t, mem.Held(ref))

			for _, call := range mem.Calls()[callsBefore:] {
				assert.NotContains(t, []string{applyCats, applyPlain, applyVIP, replaceVIP}, call)
			}

			// a new diff sees the change and applies
			again, err := writer.Diff(instantCtx(t), tt.segment, tt.input)
			require.NoError(t, err)

			_, err = again.Apply(instantCtx(t))
			require.NoError(t, err)
			assert.Equal(t, slices.Sorted(slices.Values(tt.input)), mem.Members(ref))
		})
	}
}

// TestDiff_Apply_once: a second Apply of one diff is refused, also for a diff with nothing to change.
func TestDiff_Apply_once(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		seed  []string
		input []string
	}{
		{name: "with changes", seed: []string{"a"}, input: []string{"a", "b"}},
		{name: "without changes", seed: []string{"a"}, input: []string{"a"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segPlain), tt.seed...)

			diff, err := newWriter(t, mem).Diff(instantCtx(t), segPlain, tt.input)
			require.NoError(t, err)

			_, err = diff.Apply(instantCtx(t))
			require.NoError(t, err)

			calls := len(mem.Calls())

			rep, err := diff.Apply(instantCtx(t))
			require.ErrorIs(t, err, segments.ErrApplied)
			assert.Nil(t, rep)
			assert.Len(t, mem.Calls(), calls, "the second call does not touch the store")
		})
	}
}

// TestWriter_Diff_errors: what Set refuses, Diff refuses the same way, and an unknown segment is an error.
func TestWriter_Diff_errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		segment   string
		wantErr   error
		input     []string
		opts      []segments.CallOption
		wantAdded int64
	}{
		{name: "empty input", segment: segPlain, input: nil, wantErr: segments.ErrEmptyInput},
		{name: "only invalid ids", segment: segPlain, input: []string{newlineID}, wantErr: segments.ErrEmptyInput},
		{
			name:    "empty input allowed",
			segment: segPlain,
			input:   nil,
			opts:    []segments.CallOption{segments.WithAllowEmpty()},
		},
		{name: "unknown segment", segment: segNope, input: []string{"a"}, wantErr: segments.ErrUnknownSegment},
		{
			name: "a dry run option changes nothing", segment: segPlain, input: []string{"a"},
			opts: []segments.CallOption{segments.WithDryRun()}, wantAdded: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()

			diff, err := newWriter(t, mem).Diff(instantCtx(t), tt.segment, tt.input, tt.opts...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, diff)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantAdded, diff.Added())

			_, err = diff.Apply(instantCtx(t))
			require.NoError(t, err)
			assert.Equal(t, tt.wantAdded, int64(len(mem.Members(refOf(tt.segment)))))
		})
	}
}

// TestWriter_Diff_normalises: the ids of a diff are those the writer stores.
func TestWriter_Diff_normalises(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segPlain), "keep", oldID)

	writer := newWriter(t, mem, segments.WithNormalize(segments.NormalizeTrimLower))

	diff, err := writer.Diff(instantCtx(t), segPlain, []string{" KEEP ", " New ", "new"})
	require.NoError(t, err)

	assert.Equal(t, []string{"new"}, slices.Collect(diff.Adds()))
	assert.Equal(t, []string{oldID}, slices.Collect(diff.Removes()))
}

// replica refuses every write as a read-only endpoint does and answers every read.
type replica struct {
	store.Store
}

func (replica) Lock(context.Context, *store.Ref, string, time.Duration) (bool, error) {
	return false, fmt.Errorf("lock: %w", segments.ErrReadOnly)
}

// TestWriter_Diff_readOnly: a diff works on a read-only endpoint, its Apply is refused with ErrReadOnly and writes
// nothing.
func TestWriter_Diff_readOnly(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segPlain), "a")

	diff, err := newWriter(t, replica{Store: mem}).Diff(instantCtx(t), segPlain, []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), diff.Added())

	_, err = diff.Apply(instantCtx(t))
	require.ErrorIs(t, err, segments.ErrReadOnly)
	assert.Equal(t, []string{"a"}, mem.Members(refOf(segPlain)))
	assert.Empty(t, writeCalls(mem))
}

// TestDiff_Apply_lockHeld: another writer holds the lock, so Apply is refused and writes nothing.
func TestDiff_Apply_lockHeld(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem)

	diff, err := writer.Diff(instantCtx(t), segPlain, []string{"a"})
	require.NoError(t, err)

	mem.Hold(refOf(segPlain), otherToken)

	_, err = diff.Apply(instantCtx(t))
	require.ErrorIs(t, err, segments.ErrWriterRunning)
	assert.Empty(t, mem.Members(refOf(segPlain)))

	// a refused Apply does not use the diff up
	mem.Expire(refOf(segPlain))

	_, err = diff.Apply(instantCtx(t))
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, mem.Members(refOf(segPlain)))
}

// TestDiff_Apply_waiting: an Apply that waits for another Apply of the same diff returns when its own context ends; one
// whose context lives waits for the running call and finds the diff applied. The running call applies the diff once.
func TestDiff_Apply_waiting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		wantMembers []string
		cancel      bool
	}{
		{
			name: "the waiting call's context ends", cancel: true, wantErr: context.Canceled,
			wantMembers: []string{"a"},
		},
		{name: "the waiting call's context lives", wantErr: segments.ErrApplied, wantMembers: []string{"a"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			entered := make(chan struct{})
			release := make(chan struct{})

			writer := newWriter(t, mem)
			step := segmentpending.BeforeWrite(writer, func(context.Context) error {
				close(entered)
				<-release

				return nil
			})

			diff, err := writer.Diff(instantCtx(t), segPlain, []string{"a"}, step)
			require.NoError(t, err)

			first := make(chan error, 1)

			go func() {
				_, applyErr := diff.Apply(context.WithoutCancel(instantCtx(t)))
				first <- applyErr
			}()

			<-entered

			ctx, cancel := context.WithCancel(instantCtx(t))
			defer cancel()

			if tt.cancel {
				cancel()
			}

			type result struct {
				rep *segments.Report
				err error
			}

			second := make(chan result, 1)

			go func() {
				rep, applyErr := diff.Apply(ctx)
				second <- result{rep: rep, err: applyErr}
			}()

			if tt.cancel {
				got := <-second
				require.ErrorIs(t, got.err, tt.wantErr)
				assert.Nil(t, got.rep)

				second <- got
			}

			close(release)
			require.NoError(t, <-first)

			got := <-second
			require.ErrorIs(t, got.err, tt.wantErr)
			assert.Nil(t, got.rep)
			assert.Equal(t, tt.wantMembers, mem.Members(refOf(segPlain)))
		})
	}
}
