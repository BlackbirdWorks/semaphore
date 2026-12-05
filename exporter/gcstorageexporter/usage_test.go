package gcstorageexporter_test

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter/gcstorageexporter"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

// usageParquet is the format of the parquet files.
const usageParquet = "parquet"

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		format      string
		csvTemplate string
		wantBody    string
		wantSuffix  string
		wantParquet bool
	}{
		{
			name: "json", format: protocol.FormatJSON, wantSuffix: ".json",
			wantBody: usagefixture.JSONFirst() + "\n" + usagefixture.JSONSecond() + "\n",
		},
		{
			name: "csv with the default template of a usage record", format: protocol.FormatCSV, wantSuffix: ".csv",
			wantBody: usagefixture.CSVFirst() + usagefixture.CSVSecond(),
		},
		{
			name: "csv with a template of the operator", format: protocol.FormatCSV, wantSuffix: ".csv",
			csvTemplate: "{{ .FlagSet}},{{ .Count}}\n", wantBody: "tenant,42\nother,1\n",
		},
		{
			name: "parquet with the schema of a usage record", format: usageParquet, wantSuffix: ".parquet",
			wantParquet: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := GoogleCloudStorageHandler{objects: map[string]string{}}
			srv := httptest.NewTLSServer(handler.handler(t))
			t.Cleanup(srv.Close)

			client := http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
			exp := gcstorageexporter.Exporter{
				Bucket: "usage", Format: tt.format, CsvTemplate: tt.csvTemplate,
				Options: []option.ClientOption{
					option.WithEndpoint(srv.URL), option.WithoutAuthentication(), option.WithHTTPClient(&client),
				},
			}

			require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

			handler.mu.Lock()
			defer handler.mu.Unlock()

			require.Len(t, handler.objects, 1)

			for name, body := range handler.objects {
				assert.True(t, strings.HasSuffix(name, tt.wantSuffix), name)
				assert.Contains(t, name, "flag-usage-", "usage objects have the default name of usage files")

				if tt.wantParquet {
					assert.True(t, strings.HasPrefix(body, "PAR1"))
					assert.Contains(t, body, "windowEnd")
					assert.NotContains(t, body, "contextKind")

					continue
				}

				assert.Equal(t, tt.wantBody, body)
			}
		})
	}
}
