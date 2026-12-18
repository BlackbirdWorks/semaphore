package filebatch_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/reader"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
)

// featureRow and trackingRow read back the columns of the maps of the events as text.
type featureRow struct {
	Key      string            `parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`
	Metadata map[string]string `parquet:"name=metadata, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

type trackingRow struct {
	Key               string            `parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`
	EvaluationContext map[string]string `parquet:"name=evaluationContext, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	TrackingDetails   map[string]string `parquet:"name=trackingEventDetails, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

func readRows[T any](t *testing.T, path string) []T {
	t.Helper()

	file, err := local.NewLocalFileReader(path)
	require.NoError(t, err)

	defer func() { _ = file.Close() }()

	rows, err := reader.NewParquetReader(file, new(T), 1)
	require.NoError(t, err)

	defer rows.ReadStop()

	got := make([]T, int(rows.GetNumRows()))
	require.NoError(t, rows.Read(&got))

	return got
}

// The values of the maps of an event that are not strings are written as their JSON text, not as the text of a Go
// reflection, and the map of the caller is left as it was.
func TestWriter_Write_ParquetMapValues(t *testing.T) {
	t.Parallel()

	wantText := map[string]string{
		"flag": "true", "count": "7", "ratio": "1.5", "missing": "null", "name": "text", "list": `["a",2]`,
	}

	t.Run("feature metadata", func(t *testing.T) {
		t.Parallel()

		metadata := map[string]any{
			"flag": true, "count": 7, "ratio": 1.5, "missing": nil, "name": "text", "list": []any{"a", 2},
		}
		event := &exporter.FeatureEvent{
			Kind: kindFeature, Key: randomKey, Value: "v", Metadata: metadata,
		}
		dir := t.TempDir()
		w := filebatch.Writer{OutputDir: dir, Filename: "out.parquet", Format: formatParquet}

		require.NoError(t, w.Write([]exporter.ExportableEvent{event}))

		got := readRows[featureRow](t, filepath.Join(dir, "out.parquet"))
		require.Len(t, got, 1)
		assert.Equal(t, wantText, got[0].Metadata)
		assert.Equal(t, true, metadata["flag"], "the map of the caller is not changed")
		assert.Equal(t, 7, metadata["count"])
	})

	t.Run("tracking context and details", func(t *testing.T) {
		t.Parallel()

		evaluationContext := map[string]any{"flag": true, "count": 7, "ratio": 1.5, "missing": nil, "name": "text"}
		details := map[string]any{"list": []any{"a", 2}, "flag": true}
		event := &exporter.TrackingEvent{
			Kind: kindTracking, Key: randomKey, EvaluationContext: evaluationContext, TrackingDetails: details,
		}
		dir := t.TempDir()
		w := filebatch.Writer{OutputDir: dir, Filename: "out.parquet", Format: formatParquet}

		require.NoError(t, w.Write([]exporter.ExportableEvent{event}))

		got := readRows[trackingRow](t, filepath.Join(dir, "out.parquet"))
		require.Len(t, got, 1)
		assert.Equal(t,
			map[string]string{"flag": "true", "count": "7", "ratio": "1.5", "missing": "null", "name": "text"},
			got[0].EvaluationContext,
		)
		assert.Equal(t, map[string]string{"list": `["a",2]`, "flag": "true"}, got[0].TrackingDetails)
		assert.Equal(t, true, evaluationContext["flag"], "the map of the caller is not changed")
		assert.Equal(t, true, details["flag"])
	})
}

// A Parquet file has one schema: a batch of two kinds is an error, and no file is left.
func TestWriter_Write_ParquetMixedKinds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []exporter.ExportableEvent
		want   []string
	}{
		{name: "feature and tracking", events: append(featureEvents(), trackingEvents()...), want: []string{"feature", "tracking"}},
		{name: "usage and feature", events: append(usageEvents(), featureEvents()...), want: []string{"feature", "usage"}},
		{name: "usage and tracking", events: append(trackingEvents(), usageEvents()...), want: []string{"tracking", "usage"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			w := filebatch.Writer{OutputDir: dir, Filename: "out.parquet", Format: formatParquet}

			err := w.Write(tt.events)
			require.ErrorIs(t, err, filebatch.ErrMixedKinds)

			for _, kind := range tt.want {
				assert.Contains(t, err.Error(), kind)
			}

			assert.NoFileExists(t, filepath.Join(dir, "out.parquet"))
		})
	}
}
