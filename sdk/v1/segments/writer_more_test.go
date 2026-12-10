package segments_test

import (
	"errors"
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
		name        string
		segment     string
		seed        []string
		input       []string
		remove      bool
		wantMembers []string
		wantWrites  []string
		wantMeta    map[string]string
		want        segments.Report
	}{
		{
			name: "add counts the new members", segment: "vip", seed: []string{"a"}, input: []string{"a", "b", "c", ""},
			wantMembers: []string{"a", "b", "c"}, wantWrites: []string{applyVIP, announceVIP, metaVIP},
			wantMeta: metaOf("1", "2", "set", "snapshot"),
			want: segments.Report{
				Read: 4, Accepted: 3, Added: 2, Unchanged: 1, Writes: 1, MetaVersion: 1,
				Rejected: segmentadmin.Rejections{Empty: 1},
			},
		},
		{
			name: "add of members that are there changes nothing", segment: "vip", seed: []string{"a"},
			input: []string{"a"}, wantMembers: []string{"a"}, wantWrites: []string{applyVIP},
			want: segments.Report{Read: 1, Accepted: 1, Unchanged: 1, Writes: 1},
		},
		{
			name: "remove counts the members that were there", segment: "vip", seed: []string{"a", "b"},
			input: []string{"b", "z"}, remove: true, wantMembers: []string{"a"},
			wantWrites: []string{applyVIP, announceVIP, metaVIP}, wantMeta: metaOf("1", "-1", "set", "snapshot"),
			want: segments.Report{Read: 2, Accepted: 2, Removed: 1, Unchanged: 1, Writes: 1, MetaVersion: 1},
		},
		{
			name: "a lookup keys add is never announced", segment: "cats", input: []string{"a", "b"},
			wantMembers: []string{"a", "b"}, wantWrites: []string{"APPLY cats", "WRITEMETA " + catsMeta},
			wantMeta: metaOf("1", "2", "keys", "lookup"),
			want:     segments.Report{Read: 2, Accepted: 2, Added: 2, Writes: 1, MetaVersion: 1},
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
				rep, err = writer.Remove(t.Context(), tt.segment, tt.input)
			} else {
				rep, err = writer.Add(t.Context(), tt.segment, tt.input)
			}

			require.NoError(t, err)

			rep.Version = ""

			assert.Equal(t, tt.want, *rep)
			assert.Equal(t, nonNil(tt.wantMembers), nonNil(mem.Members(ref)))
			assert.Equal(t, nonNil(tt.wantWrites), nonNil(writesSince(mem, 0)))
			assert.False(t, mem.Held(ref))

			if tt.wantMeta != nil {
				want := tt.wantMeta
				if want["members"] == "-1" {
					want["members"] = "0" // the count never goes below zero
				}

				metaKey := map[string]string{"vip": vipMeta, "cats": catsMeta}[tt.segment]
				assert.Equal(t, want, mem.Hash(metaKey))
			}
		})
	}
}

func TestWriter_AddRemove_failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prepare func(mem *segmentstest.Memory)
		wantErr error
	}{
		{name: "locked", prepare: func(mem *segmentstest.Memory) { mem.Hold(refOf("vip"), otherToken) }, wantErr: segments.ErrWriterRunning},
		{name: "batch fails", prepare: func(mem *segmentstest.Memory) { mem.Fail("APPLY", 1) }, wantErr: segments.ErrPartial},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			tt.prepare(mem)

			_, err := newWriter(t, mem).Add(t.Context(), "vip", []string{"a"})
			require.ErrorIs(t, err, tt.wantErr)

			_, err = newWriter(t, mem).Add(t.Context(), "nope", []string{"a"})
			require.ErrorIs(t, err, segments.ErrUnknownSegment)
		})
	}
}

func TestWriter_Add_batches(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ids := []string{"a", "b", "c", "d", "e"}

	rep, err := newWriter(t, mem, segments.WithBatchSize(2), segments.WithPipeline(2)).Add(t.Context(), "plain", ids)
	require.NoError(t, err)

	// 5 ids, 2 to a command, 2 commands to a round trip: 2 and 2, then 1
	assert.Equal(t, int64(5), rep.Added)
	assert.Equal(t, int64(3), rep.Writes)
	assert.Equal(t, []string{"APPLY plain", "APPLY plain", "APPLY plain", "WRITEMETA " + plainMeta},
		writesSince(mem, 0))
	assert.Equal(t, ids, mem.Members(refOf("plain")))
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
			name: "a snapshot segment is announced and counted", segment: "vip",
			wantWrites: []string{announceVIP, metaVIP}, wantVersion: true,
		},
		{name: "a lookup segment is only counted", segment: "cats", wantWrites: []string{"WRITEMETA " + catsMeta}},
		{
			name: "a version key that fails", segment: "vip", wantErr: segments.ErrNotAnnounced,
			prepare:    func(mem *segmentstest.Memory) { mem.FailFrom("ANNOUNCE", 1) },
			wantWrites: []string{announceVIP, announceVIP, announceVIP},
		},
		{
			name: "metadata that fails", segment: "vip", wantErr: segments.ErrMetaNotWritten,
			prepare:    func(mem *segmentstest.Memory) { mem.Fail("WRITEMETA", 1) },
			wantWrites: []string{announceVIP, metaVIP}, wantVersion: true,
		},
		{name: "unknown", segment: "nope", wantErr: segments.ErrUnknownSegment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.prepare != nil {
				tt.prepare(mem)
			}

			rep, err := newWriter(t, mem).Bump(t.Context(), tt.segment)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, nonNil(tt.wantWrites), nonNil(writesSince(mem, 0)))

			if rep != nil {
				assert.Equal(t, tt.wantVersion, rep.Version != "")
			}
		})
	}
}
