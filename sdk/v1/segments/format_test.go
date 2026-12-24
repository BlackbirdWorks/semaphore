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
				{name: "Remove", run: func(t *testing.T, _ *segmentstest.Memory, w *segments.Writer) error {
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
