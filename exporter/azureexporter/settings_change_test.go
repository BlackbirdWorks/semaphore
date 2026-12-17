package azureexporter_test

import (
	"context"
	"log/slog"
	"maps"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/azureexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const parquetFormat = "parquet"

// settings are the fields of the exporter that a caller may change between two calls of Export.
type settings struct {
	filename string
	format   string
	csv      string
	codec    string
}

func newSink(t *testing.T) (*blobSink, *azureexporter.Exporter) {
	t.Helper()

	sink := &blobSink{blobs: map[string]string{}}
	srv := httptest.NewServer(sink)
	t.Cleanup(srv.Close)

	return sink, &azureexporter.Exporter{
		Container: "c1", AccountName: cloudfake.AzureAccount, AccountKey: cloudfake.AzureKey(),
		ServiceURL:    (&cloudfake.Azure{}).Endpoint(srv.URL),
		ClientOptions: &azblob.ClientOptions{},
	}
}

func contents(sink *blobSink) map[string]string {
	sink.mu.Lock()
	defer sink.mu.Unlock()

	out := map[string]string{}

	for name, content := range sink.blobs {
		if strings.HasSuffix(name, ".parquet") {
			content = ""
		}

		out[name] = content
	}

	return out
}

// TestExporter_Export_SettingsChangeBetweenCalls checks that one exporter, whose settings change between calls,
// names and fills its blobs as a new exporter with the same settings does.
func TestExporter_Export_SettingsChangeBetweenCalls(t *testing.T) {
	t.Parallel()

	steps := []settings{
		{filename: "one.json"},
		{filename: "two.csv", format: protocol.FormatCSV, csv: "{{ .Key }}\n"},
		{filename: "three.csv", format: protocol.FormatCSV, csv: "{{ .UserKey }};{{ .Value }}\n"},
		{filename: "four.parquet", format: parquetFormat, codec: "GZIP"},
		{filename: "five.parquet", format: parquetFormat, codec: "SNAPPY"},
		{filename: "six.json", format: protocol.FormatJSON},
	}

	reuseSink, reused := newSink(t)
	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))
	want := map[string]string{}

	for _, step := range steps {
		freshSink, fresh := newSink(t)
		fresh.Filename, fresh.Format, fresh.CsvTemplate, fresh.ParquetCompressionCodec =
			step.filename, step.format, step.csv, step.codec

		require.NoError(t, fresh.Export(ctx, oneEvent()))

		reused.Filename, reused.Format, reused.CsvTemplate, reused.ParquetCompressionCodec =
			step.filename, step.format, step.csv, step.codec

		require.NoError(t, reused.Export(ctx, oneEvent()))

		maps.Copy(want, contents(freshSink))
	}

	got := contents(reuseSink)

	assert.Len(t, got, len(steps))
	assert.Equal(t, want, got)
}
