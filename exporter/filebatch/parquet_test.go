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

const (
	outFile = "out.parquet"
)

// featureRow and trackingRow read back the columns of the maps of the events as text.
type featureRow struct {
	Metadata map[string]string `parquet:"name=metadata, type=MAP,keytype=BYTE_ARRAY,valuetype=BYTE_ARRAY"`
}

type trackingRow struct {
	Context map[string]string `parquet:"name=evaluationContext, type=MAP,keytype=BYTE_ARRAY,valuetype=BYTE_ARRAY"`
	Details map[string]string `parquet:"name=trackingEventDetails, type=MAP,keytype=BYTE_ARRAY,valuetype=BYTE_ARRAY"`
}

// valueRow reads back the key and the value column of a feature event.
type valueRow struct {
	Key   string `parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func readRows[T any](t *testing.T, path string) []T {
	t.Helper()

	file, err := local.NewLocalFileReader(path)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = file.Close() }()

	rows, err := reader.NewParquetReader(file, new(T), 1)
	require.NoError(t, err)

	defer rows.ReadStop()

	got := make([]T, int(rows.GetNumRows()))
	require.NoError(t, rows.Read(&got))

	return got
}

// mixedValues is a map with a value of each kind that a column of text does not take as it is, and mixedText is what
// the file holds for it.
func mixedValues() map[string]any {
	return map[string]any{
		"flag": true, "count": 7, "ratio": 1.5, "missing": nil, "name": "text", "list": []any{"a", 2},
	}
}

func mixedText() map[string]string {
	return map[string]string{
		"flag": "true", "count": "7", "ratio": "1.5", "missing": "null", "name": "text", "list": `["a",2]`,
	}
}

// The values of the maps of an event that are not strings are written as their JSON text, not as the text of a Go
// reflection, and the map of the caller is left as it was.
func TestWriter_Write_ParquetMapValues(t *testing.T) {
	t.Parallel()

	t.Run("feature metadata", func(t *testing.T) {
		t.Parallel()

		metadata := mixedValues()
		event := &exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: "", UserKey: "", CreationDate: 0, Key: randomKey, Variation: "",
			Value: "v", Default: false, Version: "", Source: "", Metadata: metadata,
		}
		dir := t.TempDir()
		w := filebatch.Writer{OutputDir: dir, Filename: outFile, Format: formatParquet}

		require.NoError(t, w.Write([]exporter.ExportableEvent{event}))

		got := readRows[featureRow](t, filepath.Join(dir, outFile))
		require.Len(t, got, 1)
		assert.Equal(t, mixedText(), got[0].Metadata)
		assert.Equal(t, mixedValues(), metadata, "the map of the caller is not changed")
	})

	t.Run("tracking context and details", func(t *testing.T) {
		t.Parallel()

		evaluationContext, details := mixedValues(), mixedValues()
		event := &exporter.TrackingEvent{
			Kind: kindTracking, ContextKind: "", UserKey: "", CreationDate: 0, Key: randomKey,
			EvaluationContext: evaluationContext, TrackingDetails: details,
		}
		dir := t.TempDir()
		w := filebatch.Writer{OutputDir: dir, Filename: outFile, Format: formatParquet}

		require.NoError(t, w.Write([]exporter.ExportableEvent{event}))

		got := readRows[trackingRow](t, filepath.Join(dir, outFile))
		require.Len(t, got, 1)
		assert.Equal(t, mixedText(), got[0].Context)
		assert.Equal(t, mixedText(), got[0].Details)
		assert.Equal(t, mixedValues(), evaluationContext, "the map of the caller is not changed")
		assert.Equal(t, mixedValues(), details)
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
		{
			name:   "feature and tracking",
			events: append(featureEvents(), trackingEvents()...),
			want:   []string{kindFeature, "tracking"},
		},
		{
			name:   "usage and feature",
			events: append(usageEvents(), featureEvents()...),
			want:   []string{kindFeature, kindUsage},
		},
		{
			name:   "usage and tracking",
			events: append(trackingEvents(), usageEvents()...),
			want:   []string{"tracking", kindUsage},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			w := filebatch.Writer{OutputDir: dir, Filename: outFile, Format: formatParquet}

			err := w.Write(tt.events)
			require.ErrorIs(t, err, filebatch.ErrMixedKinds)

			for _, kind := range tt.want {
				assert.Contains(t, err.Error(), kind)
			}

			assert.NoFileExists(t, filepath.Join(dir, outFile))
		})
	}
}

// An event with a nil value (a client can send null) is written as the text null, and the events around it are
// written too: it does not fail the batch.
func TestWriter_Write_ParquetNilValue(t *testing.T) {
	t.Parallel()

	feature := func(key string, value any) exporter.ExportableEvent {
		return &exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: "", UserKey: "", CreationDate: 0, Key: key, Variation: "",
			Value: value, Default: false, Version: "", Source: "", Metadata: nil,
		}
	}

	dir := t.TempDir()
	w := filebatch.Writer{OutputDir: dir, Filename: outFile, Format: formatParquet}

	require.NoError(t, w.Write([]exporter.ExportableEvent{feature("a", true), feature("b", nil), feature("c", 3)}))

	assert.Equal(t,
		[]valueRow{{Key: "a", Value: "true"}, {Key: "b", Value: "null"}, {Key: "c", Value: "3"}},
		readRows[valueRow](t, filepath.Join(dir, outFile)))
}
