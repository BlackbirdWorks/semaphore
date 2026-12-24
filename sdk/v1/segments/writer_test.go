package segments_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// setCasesTotal is the rows of the three tables.
const setCasesTotal = 31

type setCase struct {
	prepare       func(mem *segmentstest.Memory, cancel context.CancelFunc)
	wantErr       error
	wantMeta      map[string]string
	name          string
	segment       string
	seed          []string
	input         []string
	opts          []segments.Option
	call          []segments.CallOption
	wantMembers   []string
	wantWrites    []string
	want          segments.Report
	seedMeta      bool
	wantAnnounced bool
	wantLocked    bool
	wantPending   bool // the store keeps the pending mark: the relays were not told
}

func metaOf(members, layout, mode string) map[string]string {
	return map[string]string{
		versionID: "1", "members": members, redisproto.MetaFieldLayout: layout, redisproto.MetaFieldMode: mode,
		redisproto.MetaFieldUpdatedAt:  clock.Now().UTC().Format(time.RFC3339Nano),
		redisproto.MetaFieldFormat:     "1",
		redisproto.MetaFieldNormalize:  "none",
		redisproto.MetaFieldMaxIDBytes: "512",
		redisproto.MetaFieldWriter:     "localdev",
	}
}

// metaLost is the record that a writer that lost the lock leaves on a segment that had no record: the version moved,
// the layout and mode are the writer's (the record must decode), and no count, format or writer hints are set.
func metaLost() map[string]string {
	return map[string]string{
		versionID: "1", "layout": layoutSet, "mode": "snapshot",
		"updatedAt": clock.Now().UTC().Format(time.RFC3339Nano),
	}
}

func inPlace() []segments.Option { return []segments.Option{segments.WithSwapShare(0)} }

func setCases1() []setCase {
	return []setCase{
		{
			name: "an empty store takes the list in place", segment: segVIP, input: []string{"b", "a"}, opts: inPlace(),
			wantMembers: []string{"a", "b"}, wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: metaOf("2", layoutSet, "snapshot"),
			want:     segments.Report{Read: 2, Accepted: 2, Added: 2, Writes: 1, MetaWritten: 1},
		},
		{
			name: "the same list writes nothing", segment: segVIP, seed: []string{"a", "b"}, input: []string{"b", "a"},
			opts: inPlace(), wantMembers: []string{"a", "b"}, seedMeta: true,
			want: segments.Report{Read: 2, Accepted: 2, Unchanged: 2, MetaSeen: 1},
		},
		{
			name:        "the same list with no record of it is announced and recorded once",
			segment:     segVIP,
			seed:        []string{"a", "b"},
			input:       []string{"b", "a"},
			opts:        inPlace(),
			wantMembers: []string{"a", "b"},
			wantWrites: []string{
				announceVIP,
				metaVIP,
			},
			wantAnnounced: true,
			wantMeta:      metaOf("2", layoutSet, "snapshot"),
			want:          segments.Report{Read: 2, Accepted: 2, Unchanged: 2, MetaWritten: 1},
		},
		{
			name: "a record of another count is corrected and announced", segment: segVIP, seed: []string{"a", "b"},
			input: []string{"b", "a"}, opts: inPlace(), wantMembers: []string{"a", "b"},
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) {
				mem.PlantMeta(vipMeta, &store.MetaWrite{
					UpdatedAt: clock.Now().
						UTC(),
					Layout:     store.LayoutSet,
					Mode:       modeSnapshot,
					Members:    9,
					HasMembers: true,
				})
			},
			wantWrites: []string{announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: map[string]string{
				versionID: "2", "members": "2", "layout": layoutSet, "mode": modeSnapshot,
				"updatedAt":  clock.Now().UTC().Format(time.RFC3339Nano),
				"format":     "1",
				"normalize":  "none",
				"maxIdBytes": "512",
				"writer":     "localdev",
			},
			want: segments.Report{Read: 2, Accepted: 2, Unchanged: 2, MetaWritten: 2, MetaSeen: 1},
		},
		{
			name: "adds only", segment: segVIP, seed: []string{"a"}, input: []string{"a", "b", "c"}, opts: inPlace(),
			wantMembers: []string{"a", "b", "c"}, wantWrites: []string{applyVIP, announceVIP, metaVIP},
			wantAnnounced: true, wantMeta: metaOf("3", layoutSet, "snapshot"),
			want: segments.Report{Read: 3, Accepted: 3, Added: 2, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name: "removes only", segment: segVIP, seed: []string{"a", "b", "c"}, input: []string{"a"}, opts: inPlace(),
			wantMembers: []string{"a"}, wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: metaOf("1", layoutSet, "snapshot"),
			want:     segments.Report{Read: 1, Accepted: 1, Removed: 2, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name:          "adds and removes",
			segment:       segVIP,
			seed:          []string{"a", "b"},
			input:         []string{"b", "c"},
			opts:          inPlace(),
			wantMembers:   []string{"b", "c"},
			wantWrites:    []string{applyVIP, applyVIP, announceVIP, metaVIP},
			wantAnnounced: true,
			wantMeta:      metaOf("2", layoutSet, "snapshot"),
			want: segments.Report{
				Read:        2,
				Accepted:    2,
				Added:       1,
				Removed:     1,
				Unchanged:   1,
				Writes:      2,
				MetaWritten: 1,
			},
		},
		{
			name: "a large change replaces the set whole", segment: segVIP, seed: []string{"a", "b", "c", "d"},
			input: []string{"a", "x", "y", "z"}, wantMembers: []string{"a", "x", "y", "z"},
			wantWrites: []string{replaceVIP, announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: metaOf("4", layoutSet, "snapshot"),
			want: segments.Report{
				Read: 4, Accepted: 4, Added: 3, Removed: 3, Unchanged: 1, Writes: 2, Swapped: true, MetaWritten: 1,
			},
		},
		{
			name: "a small change stays in place", segment: segVIP, seed: []string{"a", "b", "c", "d", "e", "f"},
			input: []string{"a", "b", "c", "d", "e", "x"}, wantMembers: []string{"a", "b", "c", "d", "e", "x"},
			wantWrites: []string{applyVIP, applyVIP, announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: metaOf("6", layoutSet, "snapshot"),
			want: segments.Report{
				Read: 6, Accepted: 6, Added: 1, Removed: 1, Unchanged: 5, Writes: 2, MetaWritten: 1,
			},
		},
		{
			name: "a lookup set is changed in place, never announced, whatever the share", segment: segPlain,
			seed: []string{"a", "b"}, input: []string{"c", "d"}, wantMembers: []string{"c", "d"},
			wantWrites: []string{applyPlain, applyPlain, "WRITEMETA " + plainMeta},
			wantMeta:   metaOf("2", layoutSet, "lookup"),
			want:       segments.Report{Read: 2, Accepted: 2, Added: 2, Removed: 2, Writes: 2, MetaWritten: 1},
		},
		{
			name:        "a lookup keys segment is changed in place",
			segment:     segCats,
			seed:        []string{"a", "b"},
			input:       []string{"b", "c"},
			wantMembers: []string{"b", "c"},
			wantWrites:  []string{applyCats, applyCats, "WRITEMETA " + catsMeta},
			wantMeta:    metaOf("2", layoutKeys, "lookup"),
			want: segments.Report{
				Read:        2,
				Accepted:    2,
				Added:       1,
				Removed:     1,
				Unchanged:   1,
				Writes:      2,
				MetaWritten: 1,
			},
		},
		{
			name: "an empty list is refused", segment: segVIP, seed: []string{"a"}, wantErr: segments.ErrEmptyInput,
			wantMembers: []string{"a"},
		},
		{
			name: "a list of rejected lines is refused too", segment: segVIP, seed: []string{"a"},
			input: []string{"", newlineID}, wantErr: segments.ErrEmptyInput, wantMembers: []string{"a"},
			want: segments.Report{Read: 2, Rejected: segments.Rejections{Empty: 1, Invalid: 1}},
		},
	}
}

func setCases2() []setCase {
	return []setCase{
		{
			name: "an empty list empties the segment when it is allowed", segment: segVIP, seed: []string{"a", "b"},
			opts: inPlace(), call: []segments.CallOption{segments.WithAllowEmpty()},
			wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: metaOf("0", layoutSet, "snapshot"),
			want:     segments.Report{Removed: 2, Writes: 1, MetaWritten: 1},
		},
		{
			name: "an allowed empty list can replace the set", segment: segVIP, seed: []string{"a", "b"},
			call:       []segments.CallOption{segments.WithAllowEmpty()},
			wantWrites: []string{replaceVIP, announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: metaOf("0", layoutSet, "snapshot"),
			want:     segments.Report{Removed: 2, Writes: 1, Swapped: true, MetaWritten: 1},
		},
		{
			name: "duplicates and rejected lines are counted", segment: segVIP, seed: []string{"a"},
			input: []string{"a", "a", "b", "b", ""}, opts: inPlace(), wantMembers: []string{"a", "b"},
			wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantAnnounced: true,
			wantMeta: metaOf("2", layoutSet, "snapshot"),
			want: segments.Report{
				Read: 5, Accepted: 4, Added: 1, Unchanged: 1, Duplicates: 2, Writes: 1, MetaWritten: 1,
				Rejected: segments.Rejections{Empty: 1},
			},
		},
		{
			name:    "ids are normalised as the relay does",
			segment: segVIP,
			seed:    []string{"a", "b"},
			input:   []string{spacedA, "B", tooLong, "\xff"},
			opts: append(
				inPlace(),
				segments.WithNormalize(segments.NormalizeTrimLower),
				segments.WithMaxIDBytes(4),
			),
			wantMembers: []string{"a", "b"},
			seedMeta:    true,
			want: segments.Report{
				Read: 4, Accepted: 2, Unchanged: 2, MetaSeen: 1,
				Rejected: segments.Rejections{TooLong: 1, Invalid: 1},
			},
		},
		{
			name:    "pages that repeat do not matter",
			segment: segVIP,
			seed:    []string{"a", "b", "c", "d", "e"},
			input:   []string{"a", "b", "c", "d", "f"},
			opts:    inPlace(),
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.WithPageSize(2, true) },
			wantMembers: []string{
				"a",
				"b",
				"c",
				"d",
				"f",
			},
			wantWrites:    []string{applyVIP, applyVIP, announceVIP, metaVIP},
			wantAnnounced: true,
			wantMeta:      metaOf("5", layoutSet, "snapshot"),
			want: segments.Report{
				Read:        5,
				Accepted:    5,
				Added:       1,
				Removed:     1,
				Unchanged:   4,
				Writes:      2,
				MetaWritten: 1,
			},
		},
		{
			name: "a dry run reports and writes nothing", segment: segVIP, seed: []string{"a"}, input: []string{"b"},
			call: []segments.CallOption{segments.WithDryRun()}, wantMembers: []string{"a"},
			want: segments.Report{Read: 1, Accepted: 1, Added: 1, Removed: 1, DryRun: true},
		},
	}
}

func setCases3() []setCase {
	return []setCase{
		{
			name: "another writer holds the lock", segment: segVIP, seed: []string{"a"}, input: []string{"b"},
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.Hold(refOf(segVIP), otherToken) },
			wantErr: segments.ErrWriterRunning, wantMembers: []string{"a"}, wantLocked: true,
		},
		{
			name:    "a lock that is lost ends the call, with no write of any kind after it",
			segment: segVIP,
			seed:    []string{"a"},
			input:   []string{"b", "c"},
			opts:    inPlace(), // the removes go first: "a" is gone when the lock is lost
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) {
				mem.AfterCall("APPLY", func() { mem.Hold(refOf(segVIP), otherToken) })
			},
			wantErr:     segments.ErrLockLost,
			wantMembers: []string(nil),
			wantLocked:  true,
			wantWrites: []string{
				applyVIP,
				applyVIP,
			}, // the new holder signals: no announcement, no record, no clear
			wantMeta:    map[string]string{},
			wantPending: true, // the mark stays for the next writer or a bump
			want:        segments.Report{Read: 2, Accepted: 2, Removed: 1, Writes: 2},
		},
		{
			name:    "a stopped context leaves the lock released",
			segment: segVIP,
			seed:    []string{"a"},
			input:   []string{"b"},
			opts:    inPlace(),
			prepare: func(mem *segmentstest.Memory, cancel context.CancelFunc) {
				mem.AfterCall("APPLY", cancel) // the removes go first
			},
			wantErr:       context.Canceled,
			wantMembers:   []string(nil),
			wantWrites:    []string{applyVIP, announceVIP, metaVIP},
			wantAnnounced: true,
			wantMeta:      metaOf("0", layoutSet, "snapshot"),
			want:          segments.Report{Read: 1, Accepted: 1, Removed: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name: "a failed batch is partial, announced and recorded with the real count", segment: segVIP,
			seed: []string{"a"}, input: []string{"b"}, opts: inPlace(),
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.Fail("APPLY", 1) },
			wantErr: segments.ErrPartial, wantMembers: []string{"a"},
			wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantAnnounced: true,
			// no answer about the write: the call cannot prove what it did, so it records the version only and leaves its mark
			wantMeta: metaLost(), wantPending: true,
			want: segments.Report{Read: 1, Accepted: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name:    "a failed swap leaves the set and the lock released",
			segment: segVIP,
			seed:    []string{"a"},
			input: []string{
				"b",
			},
			prepare:     func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.Fail("REPLACE", 1) },
			wantErr:     segmentstest.ErrInjected,
			wantMembers: []string{"a"},
			wantWrites:  []string{replaceVIP},
			want:        segments.Report{Read: 1, Accepted: 1},
		},
		{
			name: "a version key that cannot be written is told, and the metadata is still written", segment: segVIP,
			input: []string{"a"}, opts: inPlace(),
			prepare:     func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.FailFrom("ANNOUNCE", 1) },
			wantErr:     segments.ErrNotAnnounced,
			wantMembers: []string{"a"}, wantWrites: []string{applyVIP, announceVIP, announceVIP, announceVIP, metaVIP},
			wantMeta: metaOf("1", layoutSet, "snapshot"), wantPending: true,
			want: segments.Report{Read: 1, Accepted: 1, Added: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name: "metadata that cannot be written is told", segment: segVIP, input: []string{"a"}, opts: inPlace(),
			prepare:     func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.Fail("WRITEMETA", 1) },
			wantErr:     segments.ErrMetaNotWritten,
			wantMembers: []string{"a"}, wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantAnnounced: true,
			want: segments.Report{Read: 1, Accepted: 1, Added: 1, Writes: 1},
		},
		{
			name: "a lock that another writer took before the swap leaves the set and tells nobody", segment: segVIP,
			seed: []string{"a"}, input: []string{"b"}, wantMembers: []string{"a"}, wantLocked: true,
			wantErr: segments.ErrLockLost,
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) {
				mem.AfterCall("LOCK", func() { mem.Hold(refOf(segVIP), otherToken) })
			},
			wantWrites: []string{}, want: segments.Report{Read: 1, Accepted: 1},
		},
		{
			name: "the store cannot be read", segment: segVIP, input: []string{"a"},
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.Fail("SCAN", 1) },
			wantErr: segmentstest.ErrInjected,
		},
		{
			name: "the lock cannot be taken", segment: segVIP, input: []string{"a"},
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.FailFrom("LOCK", 1) },
			wantErr: segmentstest.ErrInjected,
		},
	}
}

func TestWriter_Set(t *testing.T) {
	t.Parallel()

	all := make([]setCase, 0, setCasesTotal)

	all = append(all, setCases1()...)
	all = append(all, setCases2()...)
	all = append(all, setCases3()...)

	for _, tt := range all {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ctx, cancel := context.WithCancel(instantCtx(t))
			t.Cleanup(cancel)

			ref := refOf(tt.segment)
			mem.Seed(ref, tt.seed...)

			if tt.seedMeta {
				mem.PlantMeta(vipMeta, &store.MetaWrite{
					UpdatedAt: clock.Now().UTC(), Layout: store.LayoutSet, Mode: modeSnapshot,
					Members: int64(len(tt.seed)), HasMembers: true,
				})
			}

			if tt.prepare != nil {
				tt.prepare(mem, cancel)
			}

			before := len(mem.Calls())

			rep, err := newWriter(t, mem, tt.opts...).Set(ctx, tt.segment, tt.input, tt.call...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.NotNil(t, rep)

			version := rep.Announced
			rep.Announced, rep.MetaEpoch = "", "" // both are random

			assert.Equal(t, tt.want, *rep)
			assert.Equal(t, tt.wantAnnounced, version != "")
			assert.Equal(t, tt.wantAnnounced, mem.Version(vipVersion) == version && version != "")
			assert.Equal(t, nonNil(tt.wantMembers), nonNil(mem.Members(ref)))
			assert.Equal(t, nonNil(tt.wantWrites), nonNil(writesSince(mem, before)))
			assert.Equal(t, tt.wantLocked, mem.Held(ref))
			assert.Empty(t, mem.Version(plainVers))

			if tt.wantMeta != nil {
				metaKey := map[string]string{segVIP: vipMeta, segPlain: plainMeta, segCats: catsMeta}[tt.segment]
				hash := mem.Hash(metaKey)
				_, pending := hash["pending"]
				delete(hash, "pending")

				delete(hash, "epoch") // random: TestWriter_epoch asserts it

				assert.Equal(t, tt.wantMeta, hash)
				assert.Equal(t, tt.wantPending, pending)
			}
		})
	}
}

func nonNil(in []string) []string {
	if len(in) == 0 {
		return nil
	}

	return in
}

// writesSince are the calls that write, after the first n calls.
func writesSince(mem *segmentstest.Memory, n int) []string {
	return slices.DeleteFunc(mem.Calls()[n:], func(call string) bool {
		return !slices.ContainsFunc([]string{"APPLY ", "REPLACE ", "ANNOUNCE ", "WRITEMETA "}, func(op string) bool {
			return strings.HasPrefix(call, op)
		})
	})
}

func TestWriter_Set_twice(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem, segments.WithSwapShare(0))

	first, err := writer.Set(instantCtx(t), segVIP, []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, int64(2), first.Added)

	calls := len(mem.Calls())
	version := mem.Version(vipVersion)

	second, err := writer.Set(instantCtx(t), segVIP, []string{"b", "a"})
	require.NoError(t, err)

	want := segments.Report{Read: 2, Accepted: 2, Unchanged: 2, MetaSeen: 1, MetaEpoch: second.MetaEpoch}
	assert.Equal(t, want, *second)
	assert.Empty(t, writesSince(mem, calls))
	assert.Equal(t, version, mem.Version(vipVersion))
	assert.Equal(t, "1", mem.Hash(vipMeta)[versionID])
}

func TestWriter_Set_unknown(t *testing.T) {
	t.Parallel()

	writer := newWriter(t, segmentstest.NewMemory())

	_, err := writer.Set(instantCtx(t), segNope, []string{"a"})
	require.ErrorIs(t, err, segments.ErrUnknownSegment)
}

func TestWriter_Set_source(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()

	_, err := newWriter(t, mem, segments.WithSwapShare(0)).SetFrom(instantCtx(t), segVIP, stream(failing{}))
	require.ErrorIs(t, err, errSource)
	assert.Empty(t, mem.Members(refOf(segVIP)))
	assert.False(t, mem.Held(refOf(segVIP)))
}
