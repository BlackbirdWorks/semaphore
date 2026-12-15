package segments_test

import (
	"context"
	"fmt"
	"iter"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// keepMember is a member that no streamed call of these tests names.
const keepMember = "keep"

func numbered(from, to int) []string {
	out := make([]string, 0, to-from)

	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf("id-%05d", i))
	}

	return out
}

func announces(mem *segmentstest.Memory) int {
	return len(slices.DeleteFunc(mem.Calls(), func(call string) bool { return !strings.HasPrefix(call, "ANNOUNCE ") }))
}

// collect gives a call option that keeps the batch results, and a function that reads them.
func collect() (segments.CallOption, func() []segments.BatchResult) {
	var results []segments.BatchResult

	return segments.WithOnBatch(func(res segments.BatchResult) { results = append(results, res) }),
		func() []segments.BatchResult { return results }
}

// TestWriter_streams: check, add and remove per batch, for both layouts, at the edges of a batch and at concurrency 1
// and 8: the same totals, the right members, the results of the batches add up to the totals.
func TestWriter_streams(t *testing.T) {
	t.Parallel()

	const batch = 4

	for _, segment := range []string{segVIP, segCats} {
		for _, workers := range []int{1, 8} {
			for _, size := range []int{0, 1, batch - 1, batch, batch + 1, batch*5 + 2} {
				t.Run(fmt.Sprintf("%s/%d/%d", segment, workers, size), func(t *testing.T) {
					t.Parallel()

					mem := segmentstest.NewMemory()
					mem.Seed(refOf(segment), keepMember)

					writer := newWriter(t, mem, segments.WithBatchSize(batch), segments.WithConcurrency(workers))
					input := numbered(0, size)
					wantBatches := int64((size + batch - 1) / batch)
					want := int64(size)

					sink, results := collect()

					rep, err := writer.CheckStream(instantCtx(t), segment, list(input), sink)
					require.NoError(t, err)
					assert.Equal(t, []string{keepMember}, mem.Members(refOf(segment)), "a check writes nothing")
					assert.Zero(t, mem.Writes())
					assert.Equal(t, [3]int64{wantBatches, want, 0}, [3]int64{rep.Batches, rep.Missing, rep.Unchanged})
					assert.Len(t, results(), int(wantBatches))

					sink, results = collect()

					rep, err = writer.AddStream(instantCtx(t), segment, list(input), sink)
					require.NoError(t, err)
					assert.Equal(t, [3]int64{wantBatches, want, 0}, [3]int64{rep.Batches, rep.Added, rep.Unchanged})
					assert.Equal(t, slices.Concat(input, []string{keepMember}), mem.Members(refOf(segment)))
					assert.Equal(t, want > 0 && segment == segVIP, rep.Announced != "",
						"one bump, for a snapshot segment")

					var changed, missing int64

					for _, res := range results() {
						changed += res.Added
						missing += int64(len(res.MissingIDs))

						require.NoError(t, res.Err)
						assert.LessOrEqual(t, res.Size, batch)
					}

					assert.Equal(t, [2]int64{want, want}, [2]int64{changed, missing}, "the results add up")

					rep, err = writer.CheckStream(instantCtx(t), segment, list(input))
					require.NoError(t, err)
					assert.Equal(t, [2]int64{0, want}, [2]int64{rep.Missing, rep.Unchanged}, "all present now")

					rep, err = writer.RemoveStream(instantCtx(t), segment, list(input))
					require.NoError(t, err)
					assert.Equal(t, want, rep.Removed)
					assert.Equal(t, []string{keepMember}, mem.Members(refOf(segment)))

					rep, err = writer.CheckStream(instantCtx(t), segment, list(input))
					require.NoError(t, err)
					assert.Equal(t, [2]int64{want, 0}, [2]int64{rep.Missing, rep.Unchanged}, "all missing again")

					if segment == segVIP && size > 0 {
						assert.Equal(t, 2, announces(mem), "one announcement for the add, one for the remove")
					}
				})
			}
		}
	}
}

// TestWriter_AddStream_failures: a failed batch stops the run and says so; the same call again completes it.
func TestWriter_AddStream_failures(t *testing.T) {
	t.Parallel()

	for _, segment := range []string{segVIP, segCats} {
		t.Run(segment, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Fail("PUT", 2)

			writer := newWriter(t, mem, segments.WithBatchSize(3), segments.WithConcurrency(1))

			rep, err := writer.AddStream(instantCtx(t), segment, list(numbered(0, 30)))
			require.ErrorIs(t, err, segmentstest.ErrInjected)
			require.ErrorIs(t, err, segments.ErrPartial)
			assert.Equal(t, int64(1), rep.Failed)
			assert.Equal(t, int64(3), rep.Added, "the batch before the failure was written, no later one was started")
			assert.False(t, mem.Held(refOf(segment)), "no lock is left")

			rep, err = writer.AddStream(instantCtx(t), segment, list(numbered(0, 30)))
			require.NoError(t, err)
			assert.Equal(t, int64(27), rep.Added)
			assert.Equal(t, numbered(0, 30), mem.Members(refOf(segment)))
		})
	}
}

// TestWriter_streams_duplicatesAndInput: an id twice in a batch is checked once; an error of the input ends the call.
func TestWriter_streams_duplicatesAndInput(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem)

	rep, err := writer.AddStream(instantCtx(t), segPlain, list([]string{"a", "a", "b"}))
	require.NoError(t, err)
	assert.Equal(t, [2]int64{2, 1}, [2]int64{rep.Added, rep.Duplicates})

	broken := func(yield func(string, error) bool) {
		if yield("c", nil) {
			yield("", segmentstest.ErrInjected)
		}
	}

	_, err = writer.AddStream(instantCtx(t), segPlain, iter.Seq2[string, error](broken))
	require.ErrorIs(t, err, segmentstest.ErrInjected)
}

// TestWriter_SetStream: the set layout ends with exactly the list, through one swap; a failed run leaves the live
// segment as it was; the keys layout adds what is missing and leaves the rest.
func TestWriter_SetStream(t *testing.T) {
	t.Parallel()

	t.Run("set layout swaps the list in", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), numbered(0, 10)...)

		rep, err := newWriter(t, mem, segments.WithBatchSize(3)).SetStream(instantCtx(t), segVIP, list(numbered(5, 20)))
		require.NoError(t, err)
		assert.True(t, rep.Swapped)
		assert.Equal(t, segments.PathSwap, rep.Path)
		assert.Equal(t, [3]int64{10, 5, 5}, [3]int64{rep.Added, rep.Removed, rep.Unchanged})
		assert.NotEmpty(t, rep.Announced)
		assert.Equal(t, numbered(5, 20), mem.Members(refOf(segVIP)))
	})

	t.Run("the same list changes nothing and announces nothing", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), numbered(0, 6)...)

		rep, err := newWriter(t, mem, segments.WithBatchSize(4)).SetStream(
			instantCtx(t), segVIP, list(slices.Concat([]string{"id-00000"}, numbered(0, 6))))
		require.NoError(t, err)
		assert.Equal(t, [3]int64{0, 0, 6}, [3]int64{rep.Added, rep.Removed, rep.Unchanged})
		assert.Empty(t, rep.Announced)
		assert.Zero(t, announces(mem))
	})

	t.Run("an empty segment takes the list", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()

		rep, err := newWriter(t, mem).SetStream(instantCtx(t), segVIP, list(numbered(0, 3)))
		require.NoError(t, err)
		assert.Equal(t, [3]int64{3, 0, 0}, [3]int64{rep.Added, rep.Removed, rep.Unchanged})
		assert.NotEmpty(t, rep.Announced)
	})

	t.Run("a failed run leaves the live segment alone", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), numbered(0, 10)...)
		mem.Fail("REPLACE", 1)

		_, err := newWriter(t, mem).SetStream(instantCtx(t), segVIP, list(numbered(5, 20)))
		require.ErrorIs(t, err, segmentstest.ErrInjected)
		assert.Equal(t, numbered(0, 10), mem.Members(refOf(segVIP)))
		assert.Zero(t, announces(mem))
	})

	t.Run("keys layout adds and keeps the rest", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segCats), numbered(0, 10)...)

		writer := newWriter(t, mem, segments.WithBatchSize(3))

		rep, err := writer.SetStream(instantCtx(t), segCats, list(numbered(5, 20)))
		require.NoError(t, err)
		assert.Equal(t, int64(10), rep.Added)
		assert.Equal(t, segments.PathBatched, rep.Path)
		assert.Equal(t, numbered(0, 20), mem.Members(refOf(segCats)))
	})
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
		wantErr error
		name    string
		input   string
		want    []string
		maxLine int
	}{
		{name: "plain", input: "a\nb\nc", want: []string{"a", "b", "c"}},
		{name: "blank lines and spaces", input: "\n a \n\n\t\nb\n", want: []string{"a", "b"}},
		{name: "crlf", input: "a\r\nb\r\n", want: []string{"a", "b"}},
		{name: "empty", input: "", want: nil},
		{
			name: "a line over the bound", input: "ab\nabcdefgh\nzz\n", maxLine: 4, want: []string{"ab"},
			wantErr: segments.ErrLineTooLong,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				got    []string
				gotErr error
			)

			for id, err := range segments.Lines(strings.NewReader(tt.input), tt.maxLine) {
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
		})
	}
}

// TestLines_stop: a consumer that stops early stops the reader.
func TestLines_stop(t *testing.T) {
	t.Parallel()

	var got []string

	for id, err := range segments.Lines(strings.NewReader("a\nb\nc\n"), 0) {
		require.NoError(t, err)

		got = append(got, id)

		break
	}

	assert.Equal(t, []string{"a"}, got)
}

// TestWriter_streams_refusals: a dry run writes nothing, a lock that another writer holds refuses the start, and the
// set layout refuses an empty list and an input that fails, leaving the segment as it was.
func TestWriter_streams_refusals(t *testing.T) {
	t.Parallel()

	t.Run("a dry add is a check", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		rep, err := newWriter(t, mem).AddStream(instantCtx(t), segPlain, list(numbered(0, 3)), segments.WithDryRun())
		require.NoError(t, err)
		assert.Equal(t, [2]int64{3, 0}, [2]int64{rep.Missing, rep.Unchanged})
		assert.Empty(t, mem.Members(refOf(segPlain)))
	})

	t.Run("another writer holds the lock", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Hold(refOf(segPlain), otherToken)

		_, err := newWriter(t, mem).AddStream(instantCtx(t), segPlain, list(numbered(0, 3)))
		require.ErrorIs(t, err, segments.ErrWriterRunning)
		assert.Empty(t, mem.Members(refOf(segPlain)))
	})

	t.Run("another writer holds the lock for a swap", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Hold(refOf(segVIP), otherToken)

		_, err := newWriter(t, mem).SetStream(instantCtx(t), segVIP, list(numbered(0, 3)))
		require.ErrorIs(t, err, segments.ErrWriterRunning)
	})

	t.Run("an unknown segment", func(t *testing.T) {
		t.Parallel()

		_, err := newWriter(t, segmentstest.NewMemory()).SetStream(instantCtx(t), "nope-none", list(numbered(0, 3)))
		require.ErrorIs(t, err, segments.ErrUnknownSegment)
	})

	t.Run("an empty list for the set layout", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), "a")

		_, err := newWriter(t, mem).SetStream(instantCtx(t), segVIP, list(nil))
		require.Error(t, err)
		assert.Equal(t, []string{"a"}, mem.Members(refOf(segVIP)))
	})

	t.Run("an input that fails for the set layout", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), "a")

		broken := func(yield func(string, error) bool) {
			if yield("b", nil) {
				yield("", segmentstest.ErrInjected)
			}
		}

		_, err := newWriter(t, mem).SetStream(instantCtx(t), segVIP, iter.Seq2[string, error](broken))
		require.ErrorIs(t, err, segmentstest.ErrInjected)
		assert.Equal(t, []string{"a"}, mem.Members(refOf(segVIP)))
		assert.Zero(t, announces(mem))
	})

	t.Run("a failed remove batch", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segPlain), numbered(0, 6)...)
		mem.Fail("PUT", 1)

		_, err := newWriter(t, mem, segments.WithBatchSize(3), segments.WithConcurrency(1)).
			RemoveStream(instantCtx(t), segPlain, list(numbered(0, 6)))
		require.ErrorIs(t, err, segmentstest.ErrInjected)
	})
}

// TestWriter_streams_dryEqualsReal: with the dry option a call writes nothing and reports the counts that the real call
// then reports, for each call and both paths.
func TestWriter_streams_dryEqualsReal(t *testing.T) {
	t.Parallel()

	calls := map[string]func(*segments.Writer, context.Context, string, iter.Seq2[string, error],
		...segments.CallOption) (*segments.Report, error){
		"add":    (*segments.Writer).AddStream,
		"remove": (*segments.Writer).RemoveStream,
		"set":    (*segments.Writer).SetStream,
	}

	for name, call := range calls {
		for _, segment := range []string{segVIP, segCats} {
			t.Run(name+"/"+segment, func(t *testing.T) {
				t.Parallel()

				input := slices.Insert(numbered(5, 15), 1, "id-00005") // a repeat in the first batch
				seeded := func() *segmentstest.Memory {
					mem := segmentstest.NewMemory()
					mem.Seed(refOf(segment), numbered(0, 10)...)

					return mem
				}

				dryMem, realMem := seeded(), seeded()
				dryBefore := dryMem.Members(refOf(segment))

				dry, err := call(newWriter(t, dryMem, segments.WithBatchSize(4)), instantCtx(t), segment,
					list(input), segments.WithDryRun())
				require.NoError(t, err)

				assert.True(t, dry.DryRun)
				assert.Equal(t, dryBefore, dryMem.Members(refOf(segment)), "a dry run writes nothing")
				assert.Zero(t, dryMem.Writes())
				assert.Zero(t, announces(dryMem))
				assert.False(t, dryMem.Held(refOf(segment)))

				applied, err := call(newWriter(t, realMem, segments.WithBatchSize(4)), instantCtx(t), segment,
					list(input))
				require.NoError(t, err)

				fields := func(rep *segments.Report) [4]int64 {
					return [4]int64{rep.Added, rep.Removed, rep.Unchanged, rep.Present}
				}

				assert.Equal(t, fields(applied), fields(dry))
			})
		}
	}
}
