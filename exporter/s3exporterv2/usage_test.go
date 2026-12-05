package s3exporterv2_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/s3exporterv2"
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

			fake := newFakeS3(t, http.StatusOK)
			exp := &s3exporterv2.Exporter{
				Bucket: testBucket, Format: tt.format, CsvTemplate: tt.csvTemplate, AwsConfig: connection(fake),
			}

			require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

			got := fake.all()
			require.Len(t, got, 1)
			assert.True(t, strings.HasSuffix(got[0].path, tt.wantSuffix), got[0].path)
			assert.Contains(t, got[0].path, "/flag-usage-", "usage objects have the default name of usage files")

			if tt.wantParquet {
				assert.True(t, strings.HasPrefix(got[0].body, "PAR1"))

				for _, column := range []string{"flagSet", "lastUsed", "windowStart", "windowEnd"} {
					assert.Contains(t, got[0].body, column)
				}

				assert.NotContains(t, got[0].body, "contextKind")

				return
			}

			assert.Equal(t, tt.wantBody, got[0].body)
		})
	}
}
