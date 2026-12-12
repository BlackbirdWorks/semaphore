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

// TestWriter_epoch_record: a record that has no epoch is given one by the next write, whatever the write, and keeps it.
func TestWriter_epoch_record(t *testing.T) {
	t.Parallel()

	stamp := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		write func(t *testing.T, w *segments.Writer, id string) (*segments.Report, error)
		name  string
	}{
		{name: "a Set", write: func(t *testing.T, w *segments.Writer, id string) (*segments.Report, error) {
			t.Helper()

			return w.Set(instantCtx(t), segPlain, []string{id})
		}},
		{name: "an Add", write: func(t *testing.T, w *segments.Writer, id string) (*segments.Report, error) {
			t.Helper()

			return w.Add(instantCtx(t), segPlain, []string{id})
		}},
		{name: "a Bump", write: func(t *testing.T, w *segments.Writer, _ string) (*segments.Report, error) {
			t.Helper()

			return w.Bump(instantCtx(t), segPlain)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.PlantMeta(
				plainMeta,
				&store.MetaWrite{UpdatedAt: stamp, Layout: store.LayoutSet, Mode: store.ModeLookup},
			)

			old, found, err := mem.Meta(t.Context(), plainMeta)
			require.NoError(t, err)
			require.True(t, found)
			assert.Empty(t, old.Epoch, "the planted record has no epoch")

			writer := newWriter(t, mem)

			first, err := tt.write(t, writer, "a")
			require.NoError(t, err)
			assert.NotEmpty(t, first.MetaEpoch, "the next write sets an epoch")

			second, err := tt.write(t, writer, "b")
			require.NoError(t, err)
			assert.Equal(t, first.MetaEpoch, second.MetaEpoch, "and keeps it")
		})
	}
}

// TestWriter_epoch_lost: the store loses the record and another writer creates it again in the same store: it counts
// from one again, with an epoch of its own.
func TestWriter_epoch_lost(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem)

	first, err := writer.Add(instantCtx(t), segPlain, []string{"a"})
	require.NoError(t, err)

	mem.Wipe(refOf(segPlain), plainMeta)

	again, err := newWriter(t, mem).Add(instantCtx(t), segPlain, []string{"a"})
	require.NoError(t, err)

	assert.Equal(t, [2]int64{1, 1}, [2]int64{first.MetaWritten, again.MetaWritten}, "the same version number")
	assert.NotEqual(t, first.MetaEpoch, again.MetaEpoch, "another record, another epoch")
}
