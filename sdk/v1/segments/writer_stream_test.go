package segments_test

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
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

// TestWriter_AddFrom_inFlight: with a concurrency of two, two batches are in the store at the same time.
func TestWriter_AddFrom_inFlight(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	arrived, release := make(chan struct{}, 2), make(chan struct{})

	mem.BeforeCall("APPLY", func() {
		arrived <- struct{}{}

		<-release
	})

	writer := newWriter(t, mem, segments.WithBatchSize(2), segments.WithConcurrency(2))
	done := make(chan error, 1)

	go func() {
		_, err := writer.AddFrom(instantCtx(t), segPlain, list(numbered(0, 8)))
		done <- err
	}()

	for range 2 { // a serial writer never gets a second arrival: it would end the call first or hang the test
		select {
		case <-arrived:
		case err := <-done:
			require.Fail(t, "the call ended before two batches were in flight", "%v", err)
		}
	}

	close(release)
	require.NoError(t, <-done)
	assert.Equal(t, numbered(0, 8), mem.Members(refOf(segPlain)))
}

const fourBytes = "abcd"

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
		{name: "a line of the bound itself", input: "abcd\nab", maxLine: 4, want: []string{fourBytes, "ab"}},
		{name: "the bound itself, crlf", input: "abcd\r\nab\r\n", maxLine: 4, want: []string{fourBytes, "ab"}},
		{name: "the bound itself, no break at the end", input: "ab\nabcd", maxLine: 4, want: []string{"ab", fourBytes}},
		{
			name: "one byte over the bound at the end", input: "ab\nabcde", maxLine: 4, want: []string{"ab"},
			wantErr: segments.ErrLineTooLong,
		},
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

// TestWriter_streams_callbackPanic: a callback that panics ends the call with an error that wraps panicguard.ErrPanic
// (it does not take the process down), no batch is started after it, and the call can be run again.
func TestWriter_streams_callbackPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		concurrency int
	}{
		{name: "keys layout, one worker", segment: segCats, concurrency: 1},
		{name: "keys layout, four workers", segment: segCats, concurrency: 4},
		{name: "set layout, four workers", segment: segPlain, concurrency: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			writer := newWriter(t, mem, segments.WithBatchSize(4), segments.WithConcurrency(tt.concurrency))

			quiet := logctx.With(instantCtx(t), slog.New(slog.DiscardHandler))

			rep, err := writer.AddStream(quiet, tt.segment, list(numbered(0, 400)),
				segments.WithOnBatch(func(segments.BatchResult) { panic("callback") }))
			require.ErrorIs(t, err, panicguard.ErrPanic)
			require.ErrorIs(t, err, segments.ErrPartial)
			assert.Less(t, rep.Batches, int64(100), "no new batch starts after the panic")

			rep, err = writer.AddStream(instantCtx(t), tt.segment, list(numbered(0, 400)))
			require.NoError(t, err)
			assert.Equal(t, int64(400), rep.Added+rep.Unchanged)
			assert.Equal(t, numbered(0, 400), mem.Members(refOf(tt.segment)))
		})
	}
}

// TestWriter_SetStream_duplicates: the swap path counts an id that a batch names twice once, and reports the repeat in
// Duplicates, dry or real. An id repeated in two batches counts in each (the docs say so).
func TestWriter_SetStream_duplicates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input []string
		want  [4]int64 // Added, Unchanged, Duplicates, Accepted
		batch int
		dry   bool
	}{
		{name: "repeat in one batch, real", input: []string{"a", "a", "b", "c"}, batch: 4, want: [4]int64{3, 0, 1, 4}},
		{
			name: "repeat in one batch, dry", input: []string{"a", "a", "b", "c"}, batch: 4, dry: true,
			want: [4]int64{3, 0, 1, 4},
		},
		{
			name: "repeat in two batches counts again", input: []string{"a", "b", "a", "b"}, batch: 2,
			want: [4]int64{4, 0, 0, 4},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var opts []segments.CallOption
			if tt.dry {
				opts = append(opts, segments.WithDryRun())
			}

			writer := newWriter(t, segmentstest.NewMemory(), segments.WithBatchSize(tt.batch))

			rep, err := writer.SetStream(instantCtx(t), segVIP, list(tt.input), opts...)
			require.NoError(t, err)
			assert.Equal(t, tt.want, [4]int64{rep.Added, rep.Unchanged, rep.Duplicates, rep.Accepted})
		})
	}
}

// TestWriter_streams_storeFailures: a store that fails at each step of a streamed call ends the call with that error
// and leaves no lock; a segment that another writer holds is refused.
func TestWriter_streams_storeFailures(t *testing.T) {
	t.Parallel()

	const opContains = "CONTAINS"

	const (
		callAdd = iota
		callCheck
		callSet
	)

	tests := []struct {
		wantErr error
		name    string
		segment string
		failOp  string
		call    int
		dry     bool
		hold    bool
	}{
		{
			name: "add: the check fails", segment: segCats, call: callAdd, failOp: opContains,
			wantErr: segmentstest.ErrInjected,
		},
		{
			name: "check: the check fails", segment: segPlain, call: callCheck, failOp: opContains,
			wantErr: segmentstest.ErrInjected,
		},
		{
			name: "add: another writer holds it", segment: segPlain, call: callAdd, hold: true,
			wantErr: segments.ErrWriterRunning,
		},
		{
			name: "set swap: another writer holds it", segment: segVIP, call: callSet, hold: true,
			wantErr: segments.ErrWriterRunning,
		},
		{
			name: "set swap: the count fails", segment: segVIP, call: callSet, failOp: "COUNT",
			wantErr: segmentstest.ErrInjected,
		},
		{
			name: "set swap dry: the count fails", segment: segVIP, call: callSet, failOp: "COUNT", dry: true,
			wantErr: segmentstest.ErrInjected,
		},
		{
			name: "set swap: the check fails", segment: segVIP, call: callSet, failOp: opContains,
			wantErr: segmentstest.ErrInjected,
		},
		{
			name: "set swap dry: the check fails", segment: segVIP, call: callSet, failOp: opContains, dry: true,
			wantErr: segmentstest.ErrInjected,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			ref := refOf(tt.segment)

			if tt.failOp != "" {
				mem.Fail(tt.failOp, 1)
			}

			if tt.hold {
				mem.Hold(ref, otherToken)
			}

			writer := newWriter(t, mem, segments.WithBatchSize(2), segments.WithConcurrency(1))

			var opts []segments.CallOption
			if tt.dry {
				opts = append(opts, segments.WithDryRun())
			}

			var err error

			switch tt.call {
			case callAdd:
				_, err = writer.AddStream(instantCtx(t), tt.segment, list(numbered(0, 6)), opts...)
			case callCheck:
				_, err = writer.CheckStream(instantCtx(t), tt.segment, list(numbered(0, 6)), opts...)
			case callSet:
				_, err = writer.SetStream(instantCtx(t), tt.segment, list(numbered(0, 6)), opts...)
			}

			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.hold, mem.Held(ref), "no lock of the call is left")
			assert.Empty(t, mem.Members(ref), "nothing was written")
		})
	}
}

// TestWriter_SetStream_dryEmpty: a dry swap of an empty list is refused as the real one is, and with an allowed empty
// list it reports what the swap would remove.
func TestWriter_SetStream_dryEmpty(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segVIP), numbered(0, 4)...)

	writer := newWriter(t, mem)

	_, err := writer.SetStream(instantCtx(t), segVIP, list(nil), segments.WithDryRun())
	require.ErrorIs(t, err, segments.ErrEmptyInput)

	rep, err := writer.SetStream(instantCtx(t), segVIP, list(nil), segments.WithDryRun(), segments.WithAllowEmpty())
	require.NoError(t, err)
	assert.Equal(t, int64(4), rep.Removed)
	assert.Equal(t, numbered(0, 4), mem.Members(refOf(segVIP)))
}

// TestWriter_SetStream_repeatHidesNothing: an id that two batches name counts as present twice, and a swap that drops
// a member is still counted as a removal and announced.
func TestWriter_SetStream_repeatHidesNothing(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segVIP), "a", "b")

	rep, err := newWriter(t, mem, segments.WithBatchSize(1)).SetStream(instantCtx(t), segVIP, list([]string{"a", "a"}))
	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Removed)
	assert.NotEmpty(t, rep.Announced)
	assert.Equal(t, []string{"a"}, mem.Members(refOf(segVIP)))
}

// TestWriter_streams_cancelAtTheEnd: a context that ends as the input ends gives an error or a report that holds every
// accepted id; never a success that dropped the last batch.
func TestWriter_streams_cancelAtTheEnd(t *testing.T) {
	t.Parallel()

	for range 50 {
		ctx, cancel := context.WithCancel(instantCtx(t))

		input := func(yield func(string, error) bool) {
			for _, id := range []string{"a", "b", "c", "d"} {
				if !yield(id, nil) {
					return
				}
			}

			cancel()
		}

		rep, err := newWriter(t, segmentstest.NewMemory(), segments.WithBatchSize(2), segments.WithConcurrency(2)).
			CheckStream(ctx, segPlain, iter.Seq2[string, error](input))
		if err == nil {
			assert.Equal(t, int64(4), rep.Missing, "a success holds every id")
		}

		cancel()
	}
}

// TestWriter_streams_failureStopsTheInput: after a batch fails the input is not read to its end.
func TestWriter_streams_failureStopsTheInput(t *testing.T) {
	t.Parallel()

	const tail = 200_000

	mem := segmentstest.NewMemory()
	mem.Fail("CONTAINS", 1)

	var pulled int

	input := func(yield func(string, error) bool) {
		for _, id := range []string{"a", "b"} {
			if !yield(id, nil) {
				return
			}
		}

		for range tail {
			pulled++

			if !yield("", nil) { // not an id: the record is rejected and no batch is cut from it
				return
			}
		}
	}

	_, err := newWriter(t, mem, segments.WithBatchSize(2), segments.WithConcurrency(1)).
		CheckStream(instantCtx(t), segPlain, iter.Seq2[string, error](input))
	require.ErrorIs(t, err, segmentstest.ErrInjected)
	assert.Less(t, pulled, tail, "the rest of the input was not read")
}

// countingStore is a store that asks for a number of batches at once and counts the most that run together.
type countingStore struct {
	*segmentstest.Memory

	running atomic.Int64
	most    atomic.Int64
	ask     int
}

func (c *countingStore) Concurrency() int { return c.ask }

func (c *countingStore) Apply(
	ctx context.Context, ref *store.Ref, change *store.Change,
) (int64, bool, error) {
	now := c.running.Add(1)
	defer c.running.Add(-1)

	for {
		old := c.most.Load()
		if now <= old || c.most.CompareAndSwap(old, now) {
			break
		}
	}

	changed, held, err := c.Memory.Apply(ctx, ref, change)
	if err != nil {
		return changed, held, fmt.Errorf("apply: %w", err)
	}

	return changed, held, nil
}

// TestWriter_AddFrom_storeConcurrency: a writer with no WithConcurrency runs as many batches at once as the store
// asks for, never more; an option of the caller wins.
func TestWriter_AddFrom_storeConcurrency(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		opts     []segments.Option
		ask      int
		wantMost int64
	}{
		{name: "the store asks for one", ask: 1, wantMost: 1},
		{name: "the store asks for two", ask: 2, wantMost: 2},
		{
			name: "the caller asks for one, the store for four", ask: 4,
			opts: []segments.Option{segments.WithConcurrency(1)}, wantMost: 1,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			backend := &countingStore{Memory: segmentstest.NewMemory(), ask: tcase.ask}
			opts := append([]segments.Option{segments.WithBatchSize(1)}, tcase.opts...)
			writer := newWriter(t, backend, opts...)

			rep, err := writer.AddFrom(instantCtx(t), segPlain, list(numbered(0, 60)))
			require.NoError(t, err)

			assert.Equal(t, int64(60), rep.Added)
			assert.LessOrEqual(t, backend.most.Load(), tcase.wantMost, "most batches at once")
		})
	}
}

// TestWriter_AddStream_twoStreamsBothAnnounce: a stream that writes after another stream ended (and announced the
// change it saw) is announced too, so a reader of the snapshot learns of every member.
func TestWriter_AddStream_twoStreamsBothAnnounce(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem, segments.WithBatchSize(1), segments.WithConcurrency(1))

	var (
		aStarted = make(chan struct{})
		bStarted = make(chan struct{})
		aDone    = make(chan struct{})
	)

	aInput := func(yield func(string, error) bool) {
		close(aStarted)
		<-bStarted

		yield("a1", nil)
	}
	bInput := func(yield func(string, error) bool) {
		close(bStarted)

		if !yield("b1", nil) {
			return
		}

		<-aDone

		yield("b2", nil)
	}

	var wait sync.WaitGroup

	wait.Go(func() {
		defer close(aDone)

		_, err := writer.AddStream(instantCtx(t), segVIP, aInput)
		assert.NoError(t, err)
	})

	<-aStarted

	_, err := writer.AddStream(instantCtx(t), segVIP, bInput)
	require.NoError(t, err)

	wait.Wait()

	assert.Equal(t, []string{"a1", "b1", "b2"}, mem.Members(refOf(segVIP)))
	assert.Equal(t, 2, announces(mem), "the write of b2 came after the announcement of the first stream")
}

// TestWriter_AddStream_aStreamThatMarkedFirstAndWritesLast: the second stream replaced the pending mark of the first
// and ended (announcing, clearing the mark) before the first wrote; the write of the first is announced too.
func TestWriter_AddStream_aStreamThatMarkedFirstAndWritesLast(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem, segments.WithBatchSize(1), segments.WithConcurrency(1))

	var (
		aStarted = make(chan struct{})
		bDone    = make(chan struct{})
	)

	aInput := func(yield func(string, error) bool) {
		close(aStarted)
		<-bDone

		yield("a1", nil)
	}

	var wait sync.WaitGroup

	wait.Go(func() {
		_, err := writer.AddStream(instantCtx(t), segVIP, aInput)
		assert.NoError(t, err)
	})

	<-aStarted

	_, err := writer.AddStream(instantCtx(t), segVIP, list([]string{"b1"}))
	require.NoError(t, err)
	close(bDone)

	wait.Wait()

	assert.Equal(t, []string{"a1", "b1"}, mem.Members(refOf(segVIP)))
	assert.Equal(t, 2, announces(mem), "the write of a1 came after the announcement of the second stream")
}
