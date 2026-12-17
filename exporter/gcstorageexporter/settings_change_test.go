package gcstorageexporter_test

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/gcstorageexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const parquetFormat = "parquet"

// settings are the fields of the exporter that a caller may change between two calls of Export.
type settings struct {
	filename string
	format   string
	csv      string
	codec    string
}

func newBucket(t *testing.T) (*GoogleCloudStorageHandler, []option.ClientOption) {
	t.Helper()

	handler := &GoogleCloudStorageHandler{objects: map[string]string{}}
	serv := httptest.NewTLSServer(handler.handler(t))
	t.Cleanup(serv.Close)

	httpclient := http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}

	return handler, []option.ClientOption{
		option.WithEndpoint(serv.URL), option.WithoutAuthentication(), option.WithHTTPClient(&httpclient),
	}
}

// TestGoogleStorage_Export_SettingsChangeBetweenCalls checks that one exporter, whose settings change between
// calls, names and fills its objects as a new exporter with the same settings does.
func TestGoogleStorage_Export_SettingsChangeBetweenCalls(t *testing.T) {
	t.Parallel()

	steps := []settings{
		{filename: "one.json"},
		{filename: "two.csv", format: protocol.FormatCSV, csv: "{{ .Key }}\n"},
		{filename: "three.csv", format: protocol.FormatCSV, csv: "{{ .UserKey }};{{ .Value }}\n"},
		{filename: "four.parquet", format: parquetFormat, codec: "GZIP"},
		{filename: "five.parquet", format: parquetFormat, codec: "SNAPPY"},
		{filename: "six.json", format: protocol.FormatJSON},
	}

	reuseBucket, reuseOptions := newBucket(t)
	reused := &gcstorageexporter.Exporter{Bucket: fixtures.PlaceholderTest, Path: "p", Options: reuseOptions}
	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))
	events := []exporter.ExportableEvent{&exporter.FeatureEvent{
		Kind: "feature", ContextKind: "user", Key: fixtures.UserKeyRandom, Source: "SERVER", UserKey: "u1",
		CreationDate: 1617970547, Variation: "A", Value: "YO", Default: false, Version: "", Metadata: nil,
	}}
	want := map[string]string{}

	for _, step := range steps {
		freshBucket, freshOptions := newBucket(t)
		fresh := &gcstorageexporter.Exporter{
			Bucket: fixtures.PlaceholderTest, Path: "p", Options: freshOptions,
			Filename: step.filename, Format: step.format, CsvTemplate: step.csv, ParquetCompressionCodec: step.codec,
		}

		require.NoError(t, fresh.Export(ctx, events))

		reused.Filename, reused.Format, reused.CsvTemplate = step.filename, step.format, step.csv
		reused.ParquetCompressionCodec = step.codec

		require.NoError(t, reused.Export(ctx, events))

		freshBucket.mu.Lock()
		for name, content := range freshBucket.objects {
			if strings.HasSuffix(name, ".parquet") {
				content = ""
			}

			want[name] = content
		}
		freshBucket.mu.Unlock()
	}

	reuseBucket.mu.Lock()
	defer reuseBucket.mu.Unlock()

	got := map[string]string{}

	for name, content := range reuseBucket.objects {
		if strings.HasSuffix(name, ".parquet") {
			content = ""
		}

		got[name] = content
	}

	assert.Len(t, got, len(steps))
	assert.Equal(t, want, got)
}
