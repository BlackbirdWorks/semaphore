package segments_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

var errSource = errors.New("source failed")

type failing struct{}

func (failing) Next() (segmentadmin.Record, error) { return segmentadmin.Record{}, errSource }

func TestWriter_AddRemove(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantMeta    map[string]string
		name        string
		segment     string
		seed        []string
		input       []string
		wantMembers []string
		wantWrites  []string
		want        segments.Report
		remove      bool
	}{
		{
			name:        "add counts the new members",
			segment:     segVIP,
			seed:        []string{"a"},
			input:       []string{"a", "b", "c", ""},
			wantMembers: []string{"a", "b", "c"},
			wantWrites:  []string{applyVIP, announceVIP, metaVIP},
			wantMeta:    metaOf("3", layoutSet, "snapshot"),
			want: segments.Report{
				Read: 4, Accepted: 3, Added: 2, Unchanged: 1, Writes: 1, MetaWritten: 1,
				Rejected: segments.Rejections{Empty: 1},
			},
		},
		{
			name: "add of members that are there changes nothing", segment: segVIP, seed: []string{"a"},
			input: []string{"a"}, wantMembers: []string{"a"}, wantWrites: []string{applyVIP},
			want: segments.Report{Read: 1, Accepted: 1, Unchanged: 1, Writes: 1},
		},
		{
			name: "remove counts the members that were there", segment: segVIP, seed: []string{"a", "b"},
			input: []string{"b", "z"}, remove: true, wantMembers: []string{"a"},
			wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantMeta: metaOf("1", layoutSet, "snapshot"),
			want: segments.Report{Read: 2, Accepted: 2, Removed: 1, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name: "a lookup keys add is never announced", segment: segCats, input: []string{"a", "b"},
			wantMembers: []string{"a", "b"}, wantWrites: []string{applyCats, "WRITEMETA " + catsMeta},
			wantMeta: metaOf("2", layoutKeys, "lookup"),
			want:     segments.Report{Read: 2, Accepted: 2, Added: 2, Writes: 1, MetaWritten: 1},
		},
		{
			name: "a lookup keys remove counts the members that were there", segment: segCats,
			seed: []string{"a", "b"}, input: []string{"b", "z"}, remove: true, wantMembers: []string{"a"},
			wantWrites: []string{applyCats, "WRITEMETA " + catsMeta}, wantMeta: metaOf("1", layoutKeys, "lookup"),
			want: segments.Report{Read: 2, Accepted: 2, Removed: 1, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(tt.segment)
			mem.Seed(ref, tt.seed...)

			writer := newWriter(t, mem)

			var (
				rep *segments.Report
				err error
			)

			if tt.remove {
				rep, err = writer.Remove(instantCtx(t), tt.segment, tt.input)
			} else {
				rep, err = writer.Add(instantCtx(t), tt.segment, tt.input)
			}

			require.NoError(t, err)

			rep.Announced, rep.MetaEpoch = "", "" // both are random

			assert.Equal(t, tt.want, *rep)
			assert.Equal(t, nonNil(tt.wantMembers), nonNil(mem.Members(ref)))
			assert.Equal(t, nonNil(tt.wantWrites), nonNil(writesSince(mem, 0)))
			assert.False(t, mem.Held(ref))

			if tt.wantMeta != nil {
				metaKey := map[string]string{segVIP: vipMeta, segCats: catsMeta}[tt.segment]
				hash := mem.Hash(metaKey)
				delete(hash, "epoch") // random: TestWriter_epoch asserts it

				assert.Equal(t, tt.wantMeta, hash)
			}
		})
	}
}

func TestWriter_AddRemove_failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		prepare func(mem *segmentstest.Memory, segment string)
		name    string
	}{
		{
			name:    "locked",
			prepare: func(mem *segmentstest.Memory, segment string) { mem.Hold(refOf(segment), otherToken) },
			wantErr: segments.ErrWriterRunning,
		},
		{
			name:    "batch fails",
			prepare: func(mem *segmentstest.Memory, _ string) { mem.Fail("APPLY", 1) },
			wantErr: segments.ErrPartial,
		},
	}

	for _, tt := range tests {
		for _, segment := range []string{segVIP, segCats} {
			for _, remove := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s on %s remove=%t", tt.name, segment, remove), func(t *testing.T) {
					t.Parallel()

					mem := segmentstest.NewMemory()
					mem.Seed(refOf(segment), "a")
					tt.prepare(mem, segment)

					var err error
					if remove {
						_, err = newWriter(t, mem).Remove(instantCtx(t), segment, []string{"a"})
					} else {
						_, err = newWriter(t, mem).Add(instantCtx(t), segment, []string{"b"})
					}

					require.ErrorIs(t, err, tt.wantErr)
					assert.Equal(t, []string{"a"}, mem.Members(refOf(segment)), "the members are kept")

					_, err = newWriter(t, mem).Add(instantCtx(t), segNope, []string{"a"})
					require.ErrorIs(t, err, segments.ErrUnknownSegment)
				})
			}
		}
	}
}

// TestWriter_AddRemove_normalised pins that an add and a remove judge ids by their normal form, on both layouts: two
// spellings of one id are one member.
func TestWriter_AddRemove_normalised(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		seed        []string
		input       []string
		wantMembers []string
		want        segments.Report
		remove      bool
	}{
		{
			name: "set add", segment: segVIP, input: []string{spacedA, "a", "B"}, wantMembers: []string{"a", "b"},
			want: segments.Report{Read: 3, Accepted: 3, Added: 2, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name: "set remove", segment: segVIP, seed: []string{"a", "b"}, input: []string{spacedA, "a"}, remove: true,
			wantMembers: []string{"b"},
			want:        segments.Report{Read: 2, Accepted: 2, Removed: 1, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name: "keys add", segment: segCats, input: []string{spacedA, "a", "B"}, wantMembers: []string{"a", "b"},
			want: segments.Report{Read: 3, Accepted: 3, Added: 2, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name:        "keys remove",
			segment:     segCats,
			seed:        []string{"a", "b"},
			input:       []string{spacedA, "a"},
			remove:      true,
			wantMembers: []string{"b"},
			want:        segments.Report{Read: 2, Accepted: 2, Removed: 1, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(tt.segment)
			mem.Seed(ref, tt.seed...)

			writer := newWriter(t, mem, segments.WithNormalize(segments.NormalizeTrimLower))

			var (
				rep *segments.Report
				err error
			)

			if tt.remove {
				rep, err = writer.Remove(instantCtx(t), tt.segment, tt.input)
			} else {
				rep, err = writer.Add(instantCtx(t), tt.segment, tt.input)
			}

			require.NoError(t, err)

			rep.Announced, rep.MetaEpoch = "", "" // both are random

			assert.Equal(t, tt.want, *rep)
			assert.Equal(t, tt.wantMembers, mem.Members(ref))
		})
	}
}

func TestWriter_Add_batches(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ids := []string{"a", "b", "c", "d", "e"}

	rep, err := newWriter(t, mem, segments.WithBatchSize(2), segments.WithPipeline(2)).Add(instantCtx(t), segPlain, ids)
	require.NoError(t, err)

	// 5 ids, 2 to a command, 2 commands to a round trip: 2 and 2, then 1
	assert.Equal(t, int64(5), rep.Added)
	assert.Equal(t, int64(3), rep.Writes)
	assert.Equal(t, []string{applyPlain, applyPlain, applyPlain, "WRITEMETA " + plainMeta},
		writesSince(mem, 0))
	assert.Equal(t, ids, mem.Members(refOf(segPlain)))
}

func TestWriter_Bump(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare     func(mem *segmentstest.Memory)
		wantErr     error
		name        string
		segment     string
		wantWrites  []string
		wantVersion bool
	}{
		{
			name: "a snapshot segment is announced and counted", segment: segVIP,
			wantWrites: []string{announceVIP, metaVIP}, wantVersion: true,
		},
		{name: "a lookup segment without a version key is only counted", segment: segCats,
			wantWrites: []string{"WRITEMETA " + catsMeta}},
		{
			name: "a lookup segment with a version key is announced: bump is explicit", segment: segPlain,
			wantWrites: []string{"ANNOUNCE " + plainVers, "WRITEMETA " + plainMeta}, wantVersion: true,
		},
		{
			name: "a version key that fails", segment: segVIP, wantErr: segments.ErrNotAnnounced,
			prepare:    func(mem *segmentstest.Memory) { mem.FailFrom("ANNOUNCE", 1) },
			wantWrites: []string{announceVIP, announceVIP, announceVIP, metaVIP},
		},
		{
			name: "metadata that fails", segment: segVIP, wantErr: segments.ErrMetaNotWritten,
			prepare:    func(mem *segmentstest.Memory) { mem.Fail("WRITEMETA", 1) },
			wantWrites: []string{announceVIP, metaVIP}, wantVersion: true,
		},
		{name: "unknown", segment: segNope, wantErr: segments.ErrUnknownSegment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.prepare != nil {
				tt.prepare(mem)
			}

			rep, err := newWriter(t, mem).Bump(instantCtx(t), tt.segment)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, nonNil(tt.wantWrites), nonNil(writesSince(mem, 0)))

			if rep != nil {
				assert.Equal(t, tt.wantVersion, rep.Announced != "")
			}
		})
	}
}

// TestWriter_AddRemove_dryRun pins that a dry run of Add and Remove reports the planned changes from read-only lookups
// and writes nothing.
func TestWriter_AddRemove_dryRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		seed        []string
		input       []string
		wantMembers []string
		want        segments.Report
		remove      bool
	}{
		{
			name: "add reports the new ids once and the known ones as unchanged", segment: segVIP,
			seed: []string{"a"}, input: []string{"a", "b", "b", "c"}, wantMembers: []string{"a"},
			want: segments.Report{Read: 4, Accepted: 4, Added: 2, Unchanged: 2, DryRun: true},
		},
		{
			name: "remove reports the stored ids once", segment: segVIP,
			seed: []string{"a", "b"}, input: []string{"a", "a", "z"}, wantMembers: []string{"a", "b"},
			remove: true, want: segments.Report{Read: 3, Accepted: 3, Removed: 1, Unchanged: 2, DryRun: true},
		},
		{
			name: "add to a keys layout segment", segment: segCats,
			seed: []string{"a"}, input: []string{"a", "b"}, wantMembers: []string{"a"},
			want: segments.Report{Read: 2, Accepted: 2, Added: 1, Unchanged: 1, DryRun: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(tt.segment)
			mem.Seed(ref, tt.seed...)

			var (
				rep *segments.Report
				err error
			)

			writer := newWriter(t, mem)
			if tt.remove {
				rep, err = writer.Remove(instantCtx(t), tt.segment, tt.input, segments.WithDryRun())
			} else {
				rep, err = writer.Add(instantCtx(t), tt.segment, tt.input, segments.WithDryRun())
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, *rep)
			assert.Equal(t, tt.wantMembers, mem.Members(ref))
			assert.Zero(t, countCalls(mem, 0, "APPLY "+tt.segment)+countCalls(mem, 0, "LOCK "+tt.segment))
		})
	}
}

func TestWriter_AddFromRemoveFrom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		seed        []string
		input       []string
		wantMembers []string
		want        segments.Report
		remove      bool
	}{
		{
			name: "add from a stream", seed: []string{"a"}, input: []string{"a", "b"}, wantMembers: []string{"a", "b"},
			want: segments.Report{Read: 2, Accepted: 2, Added: 1, Unchanged: 1, Writes: 1, MetaWritten: 1},
		},
		{
			name: "remove from a stream", seed: []string{"a", "b"}, input: []string{"b"}, remove: true,
			wantMembers: []string{"a"},
			want:        segments.Report{Read: 1, Accepted: 1, Removed: 1, Writes: 1, MetaWritten: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(segPlain)
			mem.Seed(ref, tt.seed...)

			writer := newWriter(t, mem)

			var (
				rep *segments.Report
				err error
			)

			if tt.remove {
				rep, err = writer.RemoveFrom(instantCtx(t), segPlain, list(tt.input))
			} else {
				rep, err = writer.AddFrom(instantCtx(t), segPlain, list(tt.input))
			}

			require.NoError(t, err)

			rep.Announced, rep.MetaEpoch = "", "" // both are random

			assert.Equal(t, tt.want, *rep)
			assert.Equal(t, tt.wantMembers, mem.Members(ref))
		})
	}
}
