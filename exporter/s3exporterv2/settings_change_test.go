package s3exporterv2_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/s3exporterv2"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// settings are the fields of the exporter that a caller may change between two calls of Export.
type settings struct {
	filename string
	format   string
	csv      string
	codec    string
}

// TestExporter_Export_SettingsChangeBetweenCalls checks that one exporter, whose settings change between calls,
// names and fills its files as a new exporter with the same settings does.
func TestExporter_Export_SettingsChangeBetweenCalls(t *testing.T) {
	t.Parallel()

	steps := []settings{
		{filename: "one.json"},
		{filename: "two.csv", format: protocol.FormatCSV, csv: "{{ .Key }}\n"},
		{filename: "three.csv", format: protocol.FormatCSV, csv: "{{ .UserKey }};{{ .Value }}\n"},
		{filename: "four.parquet", format: usageParquet, codec: "GZIP"},
		{filename: "five.parquet", format: usageParquet, codec: "SNAPPY"},
		{filename: "six.json", format: protocol.FormatJSON},
	}

	reuse := newFakeS3(t, 200)
	reused := &s3exporterv2.Exporter{Bucket: testBucket, S3Path: "p", AwsConfig: connection(reuse)}
	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))
	events := []exporter.ExportableEvent{feature()}

	for i, step := range steps {
		fresh := newFakeS3(t, 200)
		fresh1 := &s3exporterv2.Exporter{
			Bucket: testBucket, S3Path: "p", AwsConfig: connection(fresh),
			Filename: step.filename, Format: step.format, CsvTemplate: step.csv, ParquetCompressionCodec: step.codec,
		}

		require.NoError(t, fresh1.Export(ctx, events))

		reused.Filename, reused.Format, reused.CsvTemplate = step.filename, step.format, step.csv
		reused.ParquetCompressionCodec = step.codec

		require.NoError(t, reused.Export(ctx, events))

		want, got := fresh.all(), reuse.all()
		require.Len(t, got, i+1)
		require.Len(t, want, 1)
		assert.Equal(t, want[0].path, got[i].path, "step %d name", i)

		if step.format != usageParquet {
			assert.Equal(t, want[0].body, got[i].body, "step %d content", i)
		}
	}
}
