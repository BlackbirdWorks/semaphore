package segments_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// breaking gives its ids and then fails: a file that is cut, a connection that drops.
type breaking struct {
	ids []string
}

func (b *breaking) Next() (segmentadmin.Record, error) {
	if len(b.ids) == 0 {
		return segmentadmin.Record{}, errSource
	}

	id := b.ids[0]
	b.ids = b.ids[1:]

	return segmentadmin.Record{ID: id}, nil
}

var (
	errStep = errors.New("step failed")
)

// writeCalls are the calls of the store that change members, metadata or the version key (the lock is not one).
func writeCalls(mem *segmentstest.Memory) []string {
	writeOps := []string{"APPLY ", "REPLACE ", "ANNOUNCE ", "WRITEMETA ", "SETPENDING ", "CLEARPENDING "}

	var got []string

	for _, call := range mem.Calls() {
		for _, op := range writeOps {
			if strings.HasPrefix(call, op) {
				got = append(got, call)
			}
		}
	}

	return got
}

// TestWriter_midInputFailure: a source that gives some ids and then fails changes nothing in a seeded segment (no
// add, no remove, no metadata, no mark, no signal), whatever the layout and the mode, and the error is the source's.
// The input is read whole before the first write by Set, and a change by Add or Remove writes nothing until a chunk
// (batch size times pipeline) is full.
func TestWriter_midInputFailure(t *testing.T) {
	t.Parallel()

	const (
		set    = "set"
		add    = "add"
		remove = "remove"
	)

	tests := []struct {
		name        string
		segment     string
		call        string
		seed        []string
		input       []string
		wantMembers []string
	}{
		{
			name:    "set on a snapshot set",
			segment: segVIP,
			call:    set,
			seed:    []string{"a", "b", "c"},
			input:   []string{"a", "x"},
		},
		{
			name:    "set on a lookup set",
			segment: segPlain,
			call:    set,
			seed:    []string{"a", "b", "c"},
			input:   []string{"a", "x"},
		},
		{
			name:    "set on a keys layout",
			segment: segCats,
			call:    set,
			seed:    []string{"a", "b", "c"},
			input:   []string{"a", "x"},
		},
		{name: "add on a snapshot set", segment: segVIP, call: add, seed: []string{"a"}, input: []string{"x", "y"}},
		{name: "add on a keys layout", segment: segCats, call: add, seed: []string{"a"}, input: []string{"x", "y"}},
		{
			name:    "remove on a snapshot set",
			segment: segVIP,
			call:    remove,
			seed:    []string{"a", "b"},
			input:   []string{"a", "b"},
		},
		{
			name:    "remove on a lookup set",
			segment: segPlain,
			call:    remove,
			seed:    []string{"a", "b"},
			input:   []string{"a", "b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(tt.segment)
			mem.Seed(ref, tt.seed...)

			writer := newWriter(t, mem)
			src := &breaking{ids: tt.input}

			var err error

			switch tt.call {
			case set:
				_, err = writer.SetFrom(instantCtx(t), tt.segment, stream(src))
			case add:
				_, err = writer.AddFrom(instantCtx(t), tt.segment, stream(src))
			default:
				_, err = writer.RemoveFrom(instantCtx(t), tt.segment, stream(src))
			}

			require.ErrorIs(t, err, errSource)
			require.NotErrorIs(t, err, segments.ErrPartial)
			assert.Equal(t, tt.seed, mem.Members(ref), "the members are as they were")
			assert.Empty(t, mem.Hash(metaKeyOf(tt.segment)), "no metadata, no pending mark")
			assert.Empty(t, mem.Version(versionKeyOf(tt.segment)), "no signal")
			assert.False(t, mem.Held(ref), "the lock is released")

			assert.Empty(t, writeCalls(mem), "no write call")
		})
	}
}

func metaKeyOf(name string) string {
	switch name {
	case segPlain:
		return plainMeta
	case segCats:
		return catsMeta
	case segBare:
		return "semaphore:segment:{bare}:meta"
	case segFree:
		return "semaphore:segment:{free}:meta"
	}

	return vipMeta
}

func versionKeyOf(name string) string {
	switch name {
	case segPlain:
		return plainVers
	case segBare, segFree:
		return "semaphore:segment:" + name + ":version" // the segment declares none: nothing is ever written there
	}

	return vipVersion
}

// TestWriter_AddFrom_midInputFailureAfterAChunk: ids that an earlier chunk of an add sent stay applied, and the
// error says so (ErrPartial) with the confirmed count, and the metadata and the signal follow, so no change is left
// unannounced.
func TestWriter_AddFrom_midInputFailureAfterAChunk(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a")

	writer := newWriter(t, mem, segments.WithBatchSize(1), segments.WithPipeline(1))

	rep, err := writer.AddFrom(instantCtx(t), segVIP, stream(&breaking{ids: []string{"x", "y"}}))

	require.ErrorIs(t, err, segments.ErrPartial)
	require.ErrorIs(t, err, errSource)
	assert.Equal(t, int64(2), rep.Added)
	assert.Equal(t, []string{"a", "x", "y"}, mem.Members(ref))
	assert.NotEmpty(t, mem.Version(vipVersion), "what was applied is announced")
	assert.Equal(t, "1", mem.Hash(vipMeta)["version"])
	assert.NotContains(t, mem.Hash(vipMeta), "pending")
}

// TestWriter_Record: the metadata of a change made by other code is written, with the one signal that Set sends: the
// version key of a snapshot segment that declares one, and never an automatic key write for a lookup segment. With
// WithKeyWritten (the change wrote the key itself) the key is not written a second time. A mark that is not the call's
// own (another writer's) makes the call announce whatever the option says, and it ends that mark by its id.
func TestWriter_Record(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		foreign     string
		earlier     string
		wantMembers string
		keyWritten  bool
		wantKey     bool
	}{
		{name: "snapshot with a key", segment: segVIP, wantMembers: "2", wantKey: true},
		{name: "snapshot without a key", segment: segBare, wantMembers: "2"},
		{name: "lookup with a key", segment: segPlain, wantMembers: "2"},
		{name: "lookup without a key", segment: segFree, wantMembers: "2"},
		{name: "snapshot with a key, written by the change", segment: segVIP, keyWritten: true, wantMembers: "2"},
		{
			name: "another writer's mark, key written by the change", segment: segVIP, foreign: "p1",
			keyWritten: true, wantMembers: "2", wantKey: true,
		},
		{
			name: "an older mark that the mark replaced, key written by the change", segment: segVIP, earlier: "old1",
			keyWritten: true, wantMembers: "2",
		},
		{
			name: "an older mark that the mark replaced, key not written by the change", segment: segVIP,
			earlier: "old1", wantMembers: "2", wantKey: true,
		},
		{name: "another writer's mark, lookup segment", segment: segPlain, foreign: "p1", wantMembers: "2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(tt.segment), "a", "b")

			writer := newWriter(t, mem)

			if tt.earlier != "" {
				mem.Mark(metaKeyOf(tt.segment), tt.earlier)
			}

			mark, err := markUnderLock(t, mem, writer, tt.segment)
			require.NoError(t, err)

			if tt.foreign != "" {
				mem.Mark(metaKeyOf(tt.segment), tt.foreign)
			}

			var opts []segmentpending.RecordOption
			if tt.keyWritten {
				opts = append(opts, segmentpending.WithKeyWritten())
			}

			rep, err := segmentpending.Record(instantCtx(t), writer, tt.segment, mark, opts...)
			require.NoError(t, err)

			assert.Equal(t, int64(1), rep.MetaWritten)
			assert.Equal(t, tt.wantKey, rep.Announced != "")
			assert.Equal(t, tt.wantKey, mem.Version(versionKeyOf(tt.segment)) != "")

			hash := mem.Hash(metaKeyOf(tt.segment))
			assert.Equal(t, tt.wantMembers, hash["members"])
			assert.NotContains(t, hash, "pending")
		})
	}

	t.Run("a read that fails is an error and writes nothing", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), "a", "b")

		writer := newWriter(t, mem)
		mark, err := markUnderLock(t, mem, writer, segVIP)
		require.NoError(t, err)

		mem.Fail("META", 1)

		before := len(mem.Calls())
		_, err = segmentpending.Record(instantCtx(t), writer, segVIP, mark)
		require.ErrorIs(t, err, segments.ErrMetaUnreadable)
		assert.Zero(t, countCalls(mem, before, "WRITEMETA "+vipMeta))
		assert.Zero(t, countCalls(mem, before, announceVIP))
		assert.NotEmpty(t, mem.Hash(vipMeta)["pending"], "the mark stays in the store")

		mem.Heal("META")

		rep, err := segmentpending.Record(instantCtx(t), writer, segVIP, mark)
		require.NoError(t, err)
		assert.Equal(t, int64(1), rep.MetaWritten)
		assert.Equal(t, 1, countCalls(mem, before, announceVIP), "one signal")
		assert.Equal(t, 1, countCalls(mem, before, "WRITEMETA "+vipMeta))
		assert.NotContains(t, mem.Hash(vipMeta), "pending")
		assert.Equal(t, "1", mem.Hash(vipMeta)["version"])
	})

	t.Run("the zero mark is refused", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), "a", "b")
		mem.Mark(vipMeta, "p1")

		_, err := segmentpending.Record(instantCtx(t), newWriter(t, mem), segVIP, segmentpending.Mark{})
		require.ErrorIs(t, err, segmentpending.ErrNoPendingMark)
		assert.Equal(t, map[string]string{"pending": "p1"}, mem.Hash(vipMeta), "nothing is written")
	})

	t.Run("a second record of one mark writes nothing", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), "a", "b")

		writer := newWriter(t, mem)
		mark, err := markUnderLock(t, mem, writer, segVIP)
		require.NoError(t, err)

		_, err = segmentpending.Record(instantCtx(t), writer, segVIP, mark)
		require.NoError(t, err)

		before := len(mem.Calls())
		rep, err := segmentpending.Record(instantCtx(t), writer, segVIP, mark)
		require.NoError(t, err)
		assert.Zero(t, rep.MetaWritten)
		assert.Empty(t, rep.Announced)
		assert.Zero(t, countCalls(mem, before, "WRITEMETA "+vipMeta))
		assert.Equal(t, "1", mem.Hash(vipMeta)["version"], "the metadata version counted up once")
	})

	t.Run("unknown", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		writer := newWriter(t, mem)
		mark, err := markUnderLock(t, mem, writer, segVIP)
		require.NoError(t, err)

		_, err = segmentpending.Record(instantCtx(t), writer, segNope, mark)
		require.ErrorIs(t, err, segments.ErrUnknownSegment)
	})
}

// TestWriter_Set_beforeWrite: the step runs once, after the input was read, and before the first write; not for a dry
// run, not for an input equal to the members, not for an input that cannot be read, and its error ends the call with
// nothing written.
func TestWriter_Set_beforeWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		src         iter.Seq2[string, error]
		stepErr     error
		wantErr     error
		name        string
		options     []segments.CallOption
		wantMembers []string
		wantRuns    int
	}{
		{
			name: "once before the writes", src: list([]string{"a", "x"}), wantRuns: 1,
			wantMembers: []string{"a", "x"},
		},
		{
			name: "not for a dry run", src: list([]string{"a", "x"}),
			options: []segments.CallOption{segments.WithDryRun()}, wantMembers: []string{"a", "b"},
		},
		{
			name: "not for an input equal to the members", src: list([]string{"b", "a"}),
			wantMembers: []string{"a", "b"},
		},
		{
			name: "not for an input that breaks", src: stream(&breaking{ids: []string{"a"}}), wantErr: errSource,
			wantMembers: []string{"a", "b"},
		},
		{
			name: "a failing step writes nothing", src: list([]string{"a", "x"}), stepErr: errStep,
			wantErr: errStep, wantRuns: 1, wantMembers: []string{"a", "b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(segPlain)
			mem.Seed(ref, "a", "b")

			runs, seen := 0, []string(nil)
			writer := newWriter(t, mem)
			step := segmentpending.BeforeWrite(writer, func(context.Context) error {
				runs++
				seen = mem.Members(ref)

				return tt.stepErr
			})

			_, err := writer.SetFrom(instantCtx(t), segPlain, tt.src, append(tt.options, step)...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantRuns, runs)
			assert.Equal(t, tt.wantMembers, mem.Members(ref))

			if runs > 0 {
				assert.Equal(t, []string{"a", "b"}, seen, "the step runs before the first write")
			}
		})
	}
}

// TestWriter_AddRemove_inheritedMark: a call that changes nothing still sends the signal that an earlier call left
// pending (it began a change and did not tell the relays), and clears the mark; it never drops it unsent.
func TestWriter_AddRemove_inheritedMark(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		remove       bool
		wantAnnounce bool
	}{
		{name: "an add of a member that is there", wantAnnounce: true},
		{name: "a remove of an id that is not there", remove: true, wantAnnounce: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(segVIP)
			mem.Seed(ref, "a")
			mem.Mark(vipMeta, "old")

			var err error

			id := "a"
			if tt.remove {
				id = "zz"
				_, err = newWriter(t, mem).Remove(instantCtx(t), segVIP, []string{id})
			} else {
				_, err = newWriter(t, mem).Add(instantCtx(t), segVIP, []string{id})
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantAnnounce, mem.Version(vipVersion) != "", "the earlier change is announced")
			assert.NotContains(t, mem.Hash(vipMeta), "pending")
			assert.Equal(t, "1", mem.Hash(vipMeta)["version"])
		})
	}
}

// TestWriter_AddRemove_inheritedMarkNoIds: a call that accepts no id (an empty list, or only ids that are refused)
// still sends the signal that an earlier call left pending, and clears the mark; the call reports its rejections.
func TestWriter_AddRemove_inheritedMarkNoIds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		ids         []string
		remove      bool
		wantInvalid int64
	}{
		{name: "an add of an empty list"},
		{name: "an add of ids that are all refused", ids: []string{newlineID}, wantInvalid: 1},
		{name: "a remove of an empty list", remove: true},
		{name: "a remove of ids that are all refused", ids: []string{newlineID}, remove: true, wantInvalid: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segVIP), "a")
			mem.Mark(vipMeta, "old")

			var (
				rep *segments.Report
				err error
			)

			if tt.remove {
				rep, err = newWriter(t, mem).Remove(instantCtx(t), segVIP, tt.ids)
			} else {
				rep, err = newWriter(t, mem).Add(instantCtx(t), segVIP, tt.ids)
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantInvalid, rep.Rejected.Invalid)
			assert.NotEmpty(t, rep.Announced, "the earlier change is announced")
			assert.NotEmpty(t, mem.Version(vipVersion))
			assert.NotContains(t, mem.Hash(vipMeta), pendingKey)
			assert.Equal(t, "1", mem.Hash(vipMeta)[versionID])
			assert.Equal(t, []string{"a"}, mem.Members(refOf(segVIP)))
		})
	}
}

// TestWriter_AddFrom_rejectedLines: a line that the input marks with Reject is counted by its reason and the call goes
// on; any other error ends the call.
func TestWriter_AddFrom_rejectedLines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		input        []error
		ids          []string
		wantRejected segments.Rejections
		wantRead     int64
		wantAdded    int64
	}{
		{
			name: "each reason has its own count", ids: []string{"a", "", "", "", "b"},
			input: []error{
				nil, segments.Reject(segments.ReasonEmpty), segments.Reject(segments.ReasonTooLong),
				segments.Reject(segments.ReasonColumn), nil,
			},
			wantRejected: segments.Rejections{Empty: 1, TooLong: 1, Column: 1}, wantRead: 5, wantAdded: 2,
		},
		{
			name: "an invalid line", ids: []string{"a", ""},
			input:        []error{nil, segments.Reject(segments.ReasonInvalid)},
			wantRejected: segments.Rejections{Invalid: 1}, wantRead: 2, wantAdded: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			lines := func(yield func(string, error) bool) {
				for i, id := range tt.ids {
					if !yield(id, tt.input[i]) {
						return
					}
				}
			}

			rep, err := newWriter(t, segmentstest.NewMemory()).AddFrom(instantCtx(t), segPlain, lines)
			require.NoError(t, err)
			assert.Equal(t, tt.wantRejected, rep.Rejected)
			assert.Equal(t, [2]int64{tt.wantRead, tt.wantAdded}, [2]int64{rep.Read, rep.Added})
		})
	}
}

// TestWriter_SetFrom_yieldedEOF: an error that matches [io.EOF] is an error of the input, never its end: the members
// that the input did not reach stay.
func TestWriter_SetFrom_yieldedEOF(t *testing.T) {
	t.Parallel()

	tests := []struct {
		yield error
		name  string
	}{
		{name: "a bare EOF", yield: io.EOF},
		{name: "a wrapped EOF", yield: fmt.Errorf("fetch next page: %w", io.EOF)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segPlain), "a", "b")

			input := func(yield func(string, error) bool) {
				if yield("a", nil) {
					yield("", tt.yield)
				}
			}

			_, err := newWriter(t, mem).SetFrom(instantCtx(t), segPlain, input)
			require.Error(t, err)
			assert.Equal(t, []string{"a", "b"}, mem.Members(refOf(segPlain)), "nothing is removed")
		})
	}
}
