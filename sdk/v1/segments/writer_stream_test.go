package segments_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// counts is what a streamed call and the plain call of the same list must agree on.
type counts struct {
	Added, Removed, Unchanged, Duplicates int64
}

func countsOf(rep *segments.Report) counts {
	return counts{Added: rep.Added, Removed: rep.Removed, Unchanged: rep.Unchanged, Duplicates: rep.Duplicates}
}

func announces(mem *segmentstest.Memory) int {
	return len(slices.DeleteFunc(mem.Calls(), func(call string) bool { return !strings.HasPrefix(call, "ANNOUNCE ") }))
}

func btoi(on bool) int {
	if on {
		return 1
	}

	return 0
}

func numbered(from, to int) []string {
	out := make([]string, 0, to-from)

	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf("id-%05d", i))
	}

	return out
}

type streamCase struct {
	name        string
	seed        []string
	input       []string
	wantMembers []string
	want        counts
	wantChanged bool
}

func streamCases() []streamCase {
	return []streamCase{
		{
			name: "empty to many", input: numbered(0, 25), wantMembers: numbered(0, 25),
			want: counts{Added: 25}, wantChanged: true,
		},
		{
			name: "the same list changes nothing", seed: numbered(0, 25), input: numbered(0, 25),
			wantMembers: numbered(0, 25), want: counts{Unchanged: 25},
		},
		{
			name: "adds only", seed: numbered(0, 10), input: numbered(0, 25), wantMembers: numbered(0, 25),
			want: counts{Added: 15, Unchanged: 10}, wantChanged: true,
		},
		{
			name: "removes only", seed: numbered(0, 25), input: numbered(0, 10), wantMembers: numbered(0, 10),
			want: counts{Removed: 15, Unchanged: 10}, wantChanged: true,
		},
		{
			name: "mixed", seed: numbered(0, 20), input: numbered(10, 35), wantMembers: numbered(10, 35),
			want: counts{Added: 15, Removed: 10, Unchanged: 10}, wantChanged: true,
		},
		{
			name: "duplicates in the input", seed: numbered(0, 5),
			input:       slices.Concat(numbered(3, 12), numbered(3, 12), numbered(8, 9)),
			wantMembers: numbered(3, 12), want: counts{Added: 7, Removed: 3, Unchanged: 2, Duplicates: 10},
			wantChanged: true,
		},
		{
			name: "less than one batch", seed: []string{"x"}, input: []string{"a", "b"},
			wantMembers: []string{"a", "b"}, want: counts{Added: 2, Removed: 1}, wantChanged: true,
		},
		{
			name: "exactly one batch", seed: numbered(0, 3), input: numbered(1, 4), wantMembers: numbered(1, 4),
			want: counts{Added: 1, Removed: 1, Unchanged: 2}, wantChanged: true,
		},
	}
}

// TestWriter_SetStream: the streamed call ends in the state of Set for every layout and mode, with the same counts, and
// announces once only when something changed, whatever the batch size and the concurrency.
func TestWriter_SetStream(t *testing.T) {
	t.Parallel()

	for _, segment := range []string{segVIP, segPlain, segCats} {
		for _, workers := range []int{1, 8} {
			for _, tt := range streamCases() {
				t.Run(fmt.Sprintf("%s/%d/%s", segment, workers, tt.name), func(t *testing.T) {
					t.Parallel()

					mem := segmentstest.NewMemory()
					plain := segmentstest.NewMemory()

					writer := newWriter(t, mem, segments.WithBatchSize(3), segments.WithConcurrency(workers))

					if len(tt.seed) > 0 { // a segment that was written before has its record
						_, err := writer.Set(instantCtx(t), segment, tt.seed)
						require.NoError(t, err)

						_, err = newWriter(t, plain).Set(instantCtx(t), segment, tt.seed)
						require.NoError(t, err)
					}

					before := announces(mem)

					rep, err := writer.SetStream(instantCtx(t), segment, list(tt.input))
					require.NoError(t, err)

					plainRep, err := newWriter(t, plain).Set(instantCtx(t), segment, tt.input)
					require.NoError(t, err)

					assert.Equal(t, tt.wantMembers, mem.Members(refOf(segment)))
					assert.Equal(t, plain.Members(refOf(segment)), mem.Members(refOf(segment)))
					assert.Equal(t, tt.want, countsOf(rep))
					assert.Zero(t, mem.StagingKeys(), "the staging set is gone")
					assert.False(t, mem.Held(refOf(segment)), "the lock is released")

					wantAnnounced := tt.wantChanged && segment == segVIP
					assert.Equal(t, wantAnnounced, rep.Announced != "")
					assert.Equal(t, plainRep.Announced != "", rep.Announced != "", "as Set announces")
					assert.Equal(t, btoi(wantAnnounced), announces(mem)-before, "one announcement, or none")
				})
			}
		}
	}
}

// TestWriter_SetStream_dryRun: a dry run writes nothing but its staging set, which it removes, and its counts are those
// of the call that follows.
func TestWriter_SetStream_dryRun(t *testing.T) {
	t.Parallel()

	for _, segment := range []string{segVIP, segCats} {
		t.Run(segment, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segment), numbered(0, 20)...)

			writer := newWriter(t, mem, segments.WithBatchSize(4), segments.WithConcurrency(4))

			var (
				lock           sync.Mutex
				added, removed bytes.Buffer
			)

			guarded := func(out *bytes.Buffer) func([]string) error {
				write := segments.LinesTo(out)

				return func(ids []string) error {
					lock.Lock()
					defer lock.Unlock()

					return write(ids)
				}
			}

			rep, err := writer.SetStream(instantCtx(t), segment, list(numbered(10, 32)), segments.WithDryRun(),
				segments.WithOnAdded(guarded(&added)), segments.WithOnRemoved(guarded(&removed)))
			require.NoError(t, err)

			assert.Equal(t, numbered(0, 20), mem.Members(refOf(segment)), "nothing was written")
			assert.Equal(t, counts{Added: 12, Removed: 10, Unchanged: 10}, countsOf(rep))
			assert.True(t, rep.DryRun)
			assert.Empty(t, rep.Announced)
			assert.Zero(t, mem.StagingKeys())

			listed := func(buf *bytes.Buffer) []string {
				ids := strings.Fields(buf.String())
				slices.Sort(ids)

				return ids
			}

			assert.Equal(t, numbered(20, 32), listed(&added))
			assert.Equal(t, numbered(0, 10), listed(&removed))

			applied, err := writer.SetStream(instantCtx(t), segment, list(numbered(10, 32)))
			require.NoError(t, err)

			assert.Equal(t, countsOf(rep), countsOf(applied))
			assert.Equal(t, numbered(10, 32), mem.Members(refOf(segment)))
		})
	}
}

// TestWriter_SetStream_failures: a failed or cancelled run leaves no staging set, and the same call again ends right.
func TestWriter_SetStream_failures(t *testing.T) {
	t.Parallel()

	errInput := errors.New("the file broke")

	tests := []struct {
		prepare func(mem *segmentstest.Memory, cancel context.CancelFunc)
		input   func() iter.Seq2[string, error]
		name    string
		wantErr error
	}{
		{
			name:    "a failed stage batch",
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.Fail("STAGE", 2) },
			input:   func() iter.Seq2[string, error] { return list(numbered(0, 30)) },
			wantErr: segmentstest.ErrInjected,
		},
		{
			name:    "a failed add batch",
			prepare: func(mem *segmentstest.Memory, _ context.CancelFunc) { mem.Fail("APPLY", 2) },
			input:   func() iter.Seq2[string, error] { return list(numbered(0, 30)) },
			wantErr: segments.ErrPartial,
		},
		{
			name: "a cancel while staging",
			prepare: func(mem *segmentstest.Memory, cancel context.CancelFunc) {
				mem.AfterCall("STAGE", cancel)
			},
			input:   func() iter.Seq2[string, error] { return list(numbered(0, 30)) },
			wantErr: context.Canceled,
		},
		{
			name:    "an input error",
			prepare: func(*segmentstest.Memory, context.CancelFunc) {},
			input: func() iter.Seq2[string, error] {
				return func(yield func(string, error) bool) {
					for _, id := range numbered(0, 7) {
						if !yield(id, nil) {
							return
						}
					}

					yield("", errInput)
				}
			},
			wantErr: errInput,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segPlain), numbered(20, 40)...)

			writer := newWriter(t, mem, segments.WithBatchSize(3), segments.WithConcurrency(1))

			ctx, cancel := context.WithCancel(instantCtx(t))
			defer cancel()

			tt.prepare(mem, cancel)

			_, err := writer.SetStream(ctx, segPlain, tt.input())
			require.ErrorIs(t, err, tt.wantErr)

			assert.Zero(t, mem.StagingKeys(), "the staging set is removed on the way out")
			assert.False(t, mem.Held(refOf(segPlain)), "the lock is released")

			rep, err := writer.SetStream(instantCtx(t), segPlain, list(numbered(0, 30)))
			require.NoError(t, err)

			assert.Equal(t, numbered(0, 30), mem.Members(refOf(segPlain)))
			assert.Equal(t, int64(30), rep.Added+rep.Unchanged)
		})
	}
}

// TestWriter_SetStream_empty: an empty list is refused unless it is allowed, and then it empties the segment.
func TestWriter_SetStream_empty(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segPlain), "a", "b")

	writer := newWriter(t, mem)

	_, err := writer.SetStream(instantCtx(t), segPlain, list(nil))
	require.ErrorIs(t, err, segments.ErrEmptyInput)
	assert.Equal(t, []string{"a", "b"}, mem.Members(refOf(segPlain)))

	rep, err := writer.SetStream(instantCtx(t), segPlain, list(nil), segments.WithAllowEmpty())
	require.NoError(t, err)

	assert.Equal(t, int64(2), rep.Removed)
	assert.Empty(t, mem.Members(refOf(segPlain)))
}

// TestWriter_AddFrom_concurrent: batches run at once and the segment ends with the union.
func TestWriter_AddFrom_concurrent(t *testing.T) {
	t.Parallel()

	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprint("remove=", remove), func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segPlain), numbered(0, 10)...)

			writer := newWriter(t, mem, segments.WithBatchSize(4), segments.WithConcurrency(6))

			var (
				rep *segments.Report
				err error
			)

			if remove {
				rep, err = writer.RemoveFrom(instantCtx(t), segPlain, list(numbered(5, 40)))
				require.NoError(t, err)
				assert.Equal(t, numbered(0, 5), mem.Members(refOf(segPlain)))
				assert.Equal(t, int64(5), rep.Removed)

				return
			}

			rep, err = writer.AddFrom(instantCtx(t), segPlain, list(numbered(5, 40)))
			require.NoError(t, err)
			assert.Equal(t, numbered(0, 40), mem.Members(refOf(segPlain)))
			assert.Equal(t, int64(30), rep.Added)
		})
	}
}

// TestLines: ids one on each line, trimmed, blank lines skipped, a line over the bound ends the input.
func TestLines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		maxLine  int
		want     []string
		wantErr  error
		wantNone bool
	}{
		{name: "plain", input: "a\nb\nc", want: []string{"a", "b", "c"}},
		{name: "blank lines and spaces", input: "\n a \n\n\t\nb\n", want: []string{"a", "b"}},
		{name: "crlf", input: "a\r\nb\r\n", want: []string{"a", "b"}},
		{name: "empty", input: "", want: nil},
		{name: "a line over the bound", input: "ab\nabcdefgh\nzz\n", maxLine: 4, want: []string{"ab"}, wantErr: segments.ErrLineTooLong},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				got     []string
				gotErr  error
				visited int
			)

			for id, err := range segments.Lines(strings.NewReader(tt.input), tt.maxLine) {
				visited++

				if err != nil {
					gotErr = err

					break
				}

				got = append(got, id)
			}

			assert.Equal(t, tt.want, got)

			if tt.wantErr != nil {
				require.ErrorIs(t, gotErr, tt.wantErr)
			} else {
				require.NoError(t, gotErr)
			}

			_ = visited
		})
	}
}

// TestLines_stop: a consumer that stops early stops the reader.
func TestLines_stop(t *testing.T) {
	t.Parallel()

	var got []string

	for id := range segments.Lines(strings.NewReader("a\nb\nc\n"), 0) {
		got = append(got, id)

		break
	}

	assert.Equal(t, []string{"a"}, got)
}
