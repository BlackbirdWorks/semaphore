package segments_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// firstID is the member that the first write of a test adds.
const firstID = "first"

// TestWriter_epoch: the metadata record gets an epoch when it is created and keeps it through every kind of change; a
// record that has none (written before the field existed) gets one at the next write; the report names the epoch of
// the record that it wrote.
func TestWriter_epoch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		change func(t *testing.T, writer *segments.Writer) (*segments.Report, error)
		name   string
	}{
		{name: "Set", change: func(t *testing.T, w *segments.Writer) (*segments.Report, error) {
			t.Helper()

			return w.Set(instantCtx(t), segPlain, []string{"x", "y"})
		}},
		{name: "Add", change: func(t *testing.T, w *segments.Writer) (*segments.Report, error) {
			t.Helper()

			return w.Add(instantCtx(t), segPlain, []string{"x"})
		}},
		{name: "Remove", change: func(t *testing.T, w *segments.Writer) (*segments.Report, error) {
			t.Helper()

			return w.Remove(instantCtx(t), segPlain, []string{firstID})
		}},
		{name: "Bump", change: func(t *testing.T, w *segments.Writer) (*segments.Report, error) {
			t.Helper()

			return w.Bump(instantCtx(t), segPlain)
		}},
		{name: "Diff.Apply", change: func(t *testing.T, w *segments.Writer) (*segments.Report, error) {
			t.Helper()

			diff, err := w.Diff(instantCtx(t), segPlain, []string{firstID, "z"})
			require.NoError(t, err)

			return diff.Apply(instantCtx(t))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			writer := newWriter(t, mem)

			created, err := writer.Add(instantCtx(t), segPlain, []string{firstID})
			require.NoError(t, err)
			require.NotEmpty(t, created.MetaEpoch, "the first write creates the record with an epoch")

			meta, found, err := mem.Meta(t.Context(), plainMeta)
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, created.MetaEpoch, meta.Epoch)

			rep, err := tt.change(t, writer)
			require.NoError(t, err)

			after, _, err := mem.Meta(t.Context(), plainMeta)
			require.NoError(t, err)
			assert.Equal(t, created.MetaEpoch, after.Epoch, "the epoch of the record does not change")
			assert.Equal(t, created.MetaEpoch, rep.MetaEpoch, "the report names the epoch of the record")
			assert.Greater(t, after.Version, meta.Version, "the change was recorded")
		})
	}
}

// TestWriter_epoch_record: a record that has no epoch is given one by the next write; a record that is lost is created
// again with another epoch.
func TestWriter_epoch_record(t *testing.T) {
	t.Parallel()

	stamp := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		prepare   func(mem *segmentstest.Memory)
		name      string
		wantFirst string
		wantSame  bool
	}{
		{
			name: "a record of the old form",
			prepare: func(mem *segmentstest.Memory) {
				mem.PlantMeta(plainMeta, &store.MetaWrite{
					UpdatedAt: stamp, Layout: store.LayoutSet, Mode: store.ModeLookup,
				})
			},
			wantSame: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			tt.prepare(mem)

			old, found, err := mem.Meta(t.Context(), plainMeta)
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, tt.wantFirst, old.Epoch, "the planted record has no epoch")

			writer := newWriter(t, mem)

			first, err := writer.Add(instantCtx(t), segPlain, []string{"a"})
			require.NoError(t, err)
			assert.NotEmpty(t, first.MetaEpoch, "the next write sets an epoch")

			second, err := writer.Add(instantCtx(t), segPlain, []string{"b"})
			require.NoError(t, err)
			assert.Equal(t, tt.wantSame, second.MetaEpoch == first.MetaEpoch, "and keeps it")
		})
	}
}

// TestWriter_epoch_lost: the store loses the record and another writer creates it again: it counts from one again, with
// an epoch of its own.
func TestWriter_epoch_lost(t *testing.T) {
	t.Parallel()

	first, err := newWriter(t, segmentstest.NewMemory()).Add(instantCtx(t), segPlain, []string{"a"})
	require.NoError(t, err)

	again, err := newWriter(t, segmentstest.NewMemory()).Add(instantCtx(t), segPlain, []string{"a"})
	require.NoError(t, err)

	assert.Equal(t, [2]int64{1, 1}, [2]int64{first.MetaWritten, again.MetaWritten}, "the same version number")
	assert.NotEqual(t, first.MetaEpoch, again.MetaEpoch, "another record, another epoch")
}
