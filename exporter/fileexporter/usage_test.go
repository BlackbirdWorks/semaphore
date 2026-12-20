package fileexporter_test

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/reader"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/fileexporter"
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
		wantContent string
		wantExt     string
	}{
		{
			name: "json", format: protocol.FormatJSON, wantExt: ".json",
			wantContent: usagefixture.JSONFirst() + "\n" + usagefixture.JSONSecond() + "\n",
		},
		{
			name: "csv with the default template of a usage record", format: protocol.FormatCSV, wantExt: ".csv",
			wantContent: usagefixture.CSVFirst() + usagefixture.CSVSecond(),
		},
		{
			name: "csv with a template of the operator", format: protocol.FormatCSV, wantExt: ".csv",
			csvTemplate: "{{ .FlagSet}},{{ .Key}},{{ .Count}}\n",
			wantContent: "tenant,my-flag,42\nother,b-flag,1\n",
		},
		{name: "parquet", format: usageParquet, wantExt: ".parquet"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			exp := &fileexporter.Exporter{Format: tt.format, OutputDir: dir, CsvTemplate: tt.csvTemplate}

			require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

			files, err := filepath.Glob(filepath.Join(dir, "flag-usage-*"))
			require.NoError(t, err)
			require.Len(t, files, 1)
			assert.Equal(t, tt.wantExt, filepath.Ext(files[0]))

			if tt.format == usageParquet {
				assert.Equal(t, usageRows(), readUsageParquet(t, files[0]))

				return
			}

			content, err := os.ReadFile(files[0])
			require.NoError(t, err)
			assert.Equal(t, tt.wantContent, string(content))
		})
	}
}

// usageRows is the rows the parquet file of the fixture records holds.
func usageRows() []exporter.UsageEvent {
	records := usagefixture.Records()
	rows := make([]exporter.UsageEvent, 0, len(records))

	for _, record := range records {
		if usage, ok := record.(*exporter.UsageEvent); ok {
			rows = append(rows, *usage)
		}
	}

	return rows
}

func readUsageParquet(t *testing.T, path string) []exporter.UsageEvent {
	t.Helper()

	file, err := local.NewLocalFileReader(path)
	require.NoError(t, err)

	defer func() { assert.NoError(t, file.Close()) }()

	pqReader, err := reader.NewParquetReader(file, new(exporter.UsageEvent), int64(runtime.NumCPU()))
	require.NoError(t, err)

	defer pqReader.ReadStop()

	got := make([]exporter.UsageEvent, pqReader.GetNumRows())
	require.NoError(t, pqReader.Read(&got))

	return got
}
