package segments_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segbridge"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func TestWriter_DefaultMaxIDBytes512(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts []segments.Option
	}{
		{name: "default option"},
		{name: "explicit zero uses default 512", opts: []segments.Option{segments.WithMaxIDBytes(0)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			writer := newWriter(t, mem, tt.opts...)

			id512 := strings.Repeat("a", 512)
			id513 := strings.Repeat("b", 513)

			rep, err := writer.Set(instantCtx(t), segVIP, []string{id512, id513})
			require.NoError(t, err)
			assert.Equal(t, int64(1), rep.Added)
			assert.Equal(t, segments.Rejections{TooLong: 1}, rep.Rejected)
			assert.Equal(t, []string{id512}, mem.Members(refOf(segVIP)))

			meta, found, err := mem.Meta(instantCtx(t), vipMeta)
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, 512, meta.MaxIDBytes)
			assert.True(t, meta.HasMaxIDBytes)
		})
	}
}

func TestWriter_RefusesUnsupportedFormat(t *testing.T) {
	t.Parallel()

	formats := []struct {
		name      string
		wantLabel string
		raw       store.Meta
	}{
		{name: "format 2", raw: store.Meta{Format: 2, FormatUnsupported: true}, wantLabel: "2"},
		{name: "invalid format", raw: store.Meta{Format: 0, FormatUnsupported: true}, wantLabel: "invalid"},
	}

	for _, fmtCase := range formats {
		t.Run(fmtCase.name, func(t *testing.T) {
			t.Parallel()

			ops := []struct {
				run  func(t *testing.T, mem *segmentstest.Memory, w *segments.Writer) error
				name string
			}{
				{name: "Set", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					_, err := w.Set(instantCtx(t), segVIP, []string{ada})

					return wrapOpErr(err)
				}},
				{name: "Add", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					_, err := w.Add(instantCtx(t), segVIP, []string{ada})

					return wrapOpErr(err)
				}},
				{name: opRemove, run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					_, err := w.Remove(instantCtx(t), segVIP, []string{ada})

					return wrapOpErr(err)
				}},
				{name: "SetStream", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					_, err := w.SetStream(instantCtx(t), segVIP, slicesSeq(ada))

					return wrapOpErr(err)
				}},
				{name: "AddStream", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					_, err := w.AddStream(instantCtx(t), segVIP, slicesSeq(ada))

					return wrapOpErr(err)
				}},
				{name: "RemoveStream", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					_, err := w.RemoveStream(instantCtx(t), segVIP, slicesSeq(ada))

					return wrapOpErr(err)
				}},
				{name: "Diff.Apply", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					diff, err := w.Diff(instantCtx(t), segVIP, []string{ada})
					require.NoError(t, err)

					_, err = diff.Apply(instantCtx(t))

					return wrapOpErr(err)
				}},
				{name: "Bump", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
					t.Helper()

					_, err := w.Bump(instantCtx(t), segVIP)

					return wrapOpErr(err)
				}},
				{
					name: "Bridge.MarkPending",
					run: func(t *testing.T, mem *segmentstest.Memory, w *segments.Writer) error {
						t.Helper()

						held, err := mem.Lock(instantCtx(t), refOf(segVIP), "tok-1", time.Minute)
						require.NoError(t, err)
						require.True(t, held)

						var opErr error

						w.Bridge(segbridge.Func[segments.Report, segments.CallOption](
							func(a segbridge.Access[segments.Report, segments.CallOption]) {
								_, opErr = a.MarkPending(instantCtx(t), segVIP, "tok-1")
							},
						))

						return wrapOpErr(opErr)
					},
				},
				{
					name: "Bridge.Record",
					run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
						t.Helper()

						var opErr error

						w.Bridge(segbridge.Func[segments.Report, segments.CallOption](
							func(a segbridge.Access[segments.Report, segments.CallOption]) {
								_, _, opErr = a.Record(instantCtx(t), segVIP, segbridge.Mark{ID: "m-1"}, false)
							},
						))

						return wrapOpErr(opErr)
					},
				},
			}

			for _, action := range ops {
				t.Run(action.name, func(t *testing.T) {
					t.Parallel()

					mem := segmentstest.NewMemory()
					mem.Seed(refOf(segVIP), ada)
					mem.PlantRawMeta(vipMeta, &fmtCase.raw)

					w := newWriter(t, mem)
					err := action.run(t, mem, w)
					require.ErrorIs(t, err, segments.ErrUnsupportedFormat)
					require.NotErrorIs(t, err, segments.ErrMetaUnreadable)
					require.NotErrorIs(t, err, segments.ErrMetaNotWritten)
					require.NotErrorIs(t, err, segments.ErrNotMarked)
				})
			}

			t.Run("Stat returns ErrUnsupportedFormat with safe Meta", func(t *testing.T) {
				t.Parallel()

				mem := segmentstest.NewMemory()
				mem.PlantRawMeta(vipMeta, &fmtCase.raw)

				w := newWriter(t, mem)
				stats, err := w.Stat(instantCtx(t), segVIP)
				require.ErrorIs(t, err, segments.ErrUnsupportedFormat)
				require.NotNil(t, stats)
				assert.True(t, stats.HasMeta)
				assert.Equal(t, fmtCase.wantLabel, stats.Meta.FormatLabel())
				assert.True(t, stats.Meta.FormatUnsupported)
			})
		})
	}
}

func wrapOpErr(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("writer op: %w", err)
}

func slicesSeq(items ...string) func(func(string, error) bool) {
	return func(yield func(string, error) bool) {
		for item := range slices.Values(items) {
			if !yield(item, nil) {
				return
			}
		}
	}
}

func TestWriter_BumpPreservesHints(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	configured := newWriter(t, mem,
		segments.WithNormalize(segments.NormalizeTrimLower),
		segments.WithMaxIDBytes(256),
	)

	_, err := configured.Set(instantCtx(t), segVIP, []string{" Ada "})
	require.NoError(t, err)

	before, found, err := mem.Meta(instantCtx(t), vipMeta)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "trimLower", before.Normalize)
	assert.Equal(t, 256, before.MaxIDBytes)

	defaults := newWriter(t, mem)
	_, err = defaults.Bump(instantCtx(t), segVIP)
	require.NoError(t, err)

	after, found, err := mem.Meta(instantCtx(t), vipMeta)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, before.Version+1, after.Version)
	assert.Equal(t, "trimLower", after.Normalize)
	assert.Equal(t, 256, after.MaxIDBytes)
	assert.True(t, after.HasMaxIDBytes)
	assert.Equal(t, before.Writer, after.Writer)
}

func TestWriter_OverLimitStoredMembers(t *testing.T) {
	t.Parallel()

	longID := strings.Repeat("x", 600)

	t.Run("default 512 keeps stored 600-byte id across Set, swap Set, and Diff", func(t *testing.T) {
		t.Parallel()

		for _, modeCase := range []struct {
			name string
			opts []segments.Option
		}{
			{name: "in-place Set", opts: inPlace()},
			{name: "swap Set", opts: []segments.Option{segments.WithSwapShare(0.1)}},
		} {
			t.Run(modeCase.name, func(t *testing.T) {
				t.Parallel()

				mem := segmentstest.NewMemory()
				mem.Seed(refOf(segVIP), longID)

				writer := newWriter(t, mem, modeCase.opts...)

				diff, err := writer.Diff(instantCtx(t), segVIP, []string{"a"})
				require.NoError(t, err)
				assert.Equal(t, int64(0), diff.Removed())
				assert.Equal(t, int64(0), diff.Unchanged())
				assert.Empty(t, slices.Collect(diff.Removes()))

				rep, err := writer.Set(instantCtx(t), segVIP, []string{"a"})
				require.NoError(t, err)
				assert.Equal(t, int64(1), rep.Added)
				assert.Equal(t, int64(0), rep.Removed)
				assert.Equal(t, int64(0), rep.Unchanged)
				assert.Equal(t, int64(1), rep.Kept.TooLong)
				assert.ElementsMatch(t, []string{"a", longID}, mem.Members(refOf(segVIP)))

				meta, found, err := mem.Meta(instantCtx(t), vipMeta)
				require.NoError(t, err)
				require.True(t, found)
				assert.Equal(t, int64(2), meta.Members)

				again, err := writer.Set(instantCtx(t), segVIP, []string{"a"})
				require.NoError(t, err)
				assert.Equal(t, int64(0), again.Writes)
				assert.Equal(t, int64(0), again.MetaWritten)
				assert.Equal(t, int64(1), again.Unchanged)
				assert.Equal(t, int64(1), again.Kept.TooLong)
			})
		}
	})

	t.Run("default 512 refuses over-limit Remove, RemoveFrom, RemoveStream, and Contains", func(t *testing.T) {
		t.Parallel()

		ops := []struct {
			run  func(t *testing.T, w *segments.Writer) error
			name string
		}{
			{name: opRemove, run: func(t *testing.T, w *segments.Writer) error {
				t.Helper()

				_, err := w.Remove(instantCtx(t), segVIP, []string{longID})

				return wrapOpErr(err)
			}},
			{name: "RemoveFrom", run: func(t *testing.T, w *segments.Writer) error {
				t.Helper()

				_, err := w.RemoveFrom(instantCtx(t), segVIP, slicesSeq(longID))

				return wrapOpErr(err)
			}},
			{name: "RemoveStream", run: func(t *testing.T, w *segments.Writer) error {
				t.Helper()

				_, err := w.RemoveStream(instantCtx(t), segVIP, slicesSeq(longID))

				return wrapOpErr(err)
			}},
			{name: "Contains", run: func(t *testing.T, w *segments.Writer) error {
				t.Helper()

				_, err := w.Contains(instantCtx(t), segVIP, longID)

				return wrapOpErr(err)
			}},
		}

		for _, action := range ops {
			t.Run(action.name, func(t *testing.T) {
				t.Parallel()

				mem := segmentstest.NewMemory()
				mem.Seed(refOf(segVIP), longID)

				err := action.run(t, newWriter(t, mem))
				require.ErrorIs(t, err, segments.ErrIDTooLong)
				assert.Contains(t, err.Error(), "WithMaxIDBytes")
				assert.NotContains(t, err.Error(), longID)
				assert.Equal(t, []string{longID}, mem.Members(refOf(segVIP)))
			})
		}
	})

	t.Run("default 512 refuses SetStream on set layout with over-limit id before swap", func(t *testing.T) {
		t.Parallel()

		for _, dry := range []bool{false, true} {
			name := "real swap"
			opts := []segments.CallOption{}

			if dry {
				name = "dry run"

				opts = append(opts, segments.WithDryRun())
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				mem := segmentstest.NewMemory()
				mem.Seed(refOf(segVIP), "a", longID)

				writer := newWriter(t, mem, segments.WithBatchSize(1))
				_, err := writer.SetStream(instantCtx(t), segVIP, slicesSeq("a", longID), opts...)
				require.ErrorIs(t, err, segments.ErrIDTooLong)
				assert.Contains(t, err.Error(), "WithMaxIDBytes")
				assert.NotContains(t, err.Error(), longID)
				assert.ElementsMatch(t, []string{"a", longID}, mem.Members(refOf(segVIP)))
				assert.Empty(t, mem.Hash(vipMeta)["pending"])
				assert.Zero(t, announces(mem))
			})
		}

		t.Run("keys layout stays add-only and keeps existing over-limit id", func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segCats), longID)

			rep, err := newWriter(t, mem).SetStream(instantCtx(t), segCats, slicesSeq("a", longID))
			require.NoError(t, err)
			assert.Equal(t, int64(1), rep.Rejected.TooLong)
			assert.Equal(t, int64(1), rep.Added)
			assert.ElementsMatch(t, []string{"a", longID}, mem.Members(refOf(segCats)))
		})
	})

	t.Run("WithMaxIDBytes 1024 lets Contains, Remove, Set, and SetStream act on 600-byte id", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segVIP), longID)

		writer := newWriter(t, mem, segments.WithMaxIDBytes(1024))

		got, err := writer.Contains(instantCtx(t), segVIP, longID)
		require.NoError(t, err)
		assert.Equal(t, []bool{true}, got)

		rem, err := writer.Remove(instantCtx(t), segVIP, []string{longID})
		require.NoError(t, err)
		assert.Equal(t, int64(1), rem.Removed)
		assert.Empty(t, mem.Members(refOf(segVIP)))

		mem.Seed(refOf(segVIP), longID)

		setRep, err := writer.Set(instantCtx(t), segVIP, []string{"a"})
		require.NoError(t, err)
		assert.Equal(t, int64(1), setRep.Removed)
		assert.Equal(t, int64(0), setRep.Kept.TooLong)
		assert.Equal(t, []string{"a"}, mem.Members(refOf(segVIP)))

		streamRep, err := writer.SetStream(instantCtx(t), segVIP, slicesSeq("a", longID))
		require.NoError(t, err)
		assert.Equal(t, int64(0), streamRep.Rejected.TooLong)
		assert.ElementsMatch(t, []string{"a", longID}, mem.Members(refOf(segVIP)))
	})
}

func TestWriter_RemoveUnknownAndMarkPendingUnheld(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem)

	_, err := writer.Remove(instantCtx(t), "unknown-seg", []string{"a"})
	require.ErrorIs(t, err, segments.ErrUnknownSegment)

	var markErr error

	writer.Bridge(segbridge.Func[segments.Report, segments.CallOption](
		func(access segbridge.Access[segments.Report, segments.CallOption]) {
			_, markErr = access.MarkPending(instantCtx(t), segVIP, "not-held")
		},
	))
	require.ErrorIs(t, markErr, segments.ErrLockLost)
	require.ErrorIs(t, markErr, segments.ErrNotMarked)
}
