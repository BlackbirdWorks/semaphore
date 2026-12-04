package filebatch_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
)

// settings are the fields of a writer that a row sets: a table cannot hold the writer itself, it holds a lock.
type settings struct {
	OutputDir               string
	Format                  string
	Filename                string
	CsvTemplate             string
	ParquetCompressionCodec string
}

func (s *settings) writer() *filebatch.Writer {
	return &filebatch.Writer{
		Format: s.Format, OutputDir: s.OutputDir, Filename: s.Filename, CsvTemplate: s.CsvTemplate,
		ParquetCompressionCodec: s.ParquetCompressionCodec,
	}
}

const (
	kindFeature   = "feature"
	userABCD      = "abcd"
	randomKey     = "random-key"
	parquetSuffix = ".parquet"
	formatJSON    = "json"
	formatCSV     = "csv"
	formatParquet = "parquet"
)

func featureEvents() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{
		&exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: "anonymousUser", UserKey: userABCD, CreationDate: 1617970547,
			Key: randomKey, Variation: "Default", Value: "YO", Source: "SERVER",
			Default:  false,
			Version:  "",
			Metadata: nil,
		},
		&exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: "anonymousUser", UserKey: "efgh", CreationDate: 1617970701,
			Key: randomKey, Variation: "Default", Value: "YO2", Source: "SERVER",
			Default:  false,
			Version:  "",
			Metadata: nil,
		},
	}
}

func trackingEvents() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{
		&exporter.TrackingEvent{
			Kind: "tracking", ContextKind: "user", UserKey: userABCD, CreationDate: 1617970547,
			Key: randomKey, EvaluationContext: map[string]any{"id": userABCD},
			TrackingDetails: map[string]any{"event": "click"},
		},
	}
}

func TestWriter_Write(t *testing.T) {
	t.Parallel()

	tests := []struct {
		set         settings
		name        string
		wantSuffix  string
		wantFormat  string
		wantContent string
		events      []exporter.ExportableEvent
		wantLines   int
	}{
		{
			name: "json by default", events: featureEvents(), wantSuffix: ".json", wantLines: 2, wantFormat: formatJSON,
		},
		{
			name: "csv in any case", set: settings{Format: "CSV"}, events: featureEvents(),
			wantSuffix: ".csv", wantLines: 2, wantFormat: formatCSV,
		},
		{
			name:       "csv with a template",
			set:        settings{Format: formatCSV, CsvTemplate: "{{ .UserKey}};{{ .Key}}\n"},
			events:     featureEvents(),
			wantSuffix: ".csv", wantFormat: formatCSV, wantContent: "abcd;random-key\nefgh;random-key\n",
		},
		{
			name:       "file name from the template",
			set:        settings{Filename: "batch-{{ .Format}}"},
			events:     featureEvents(),
			wantSuffix: "batch-json", wantLines: 2, wantFormat: formatJSON,
		},
		{
			name:   "parquet of feature events",
			set:    settings{Format: formatParquet},
			events: featureEvents(), wantSuffix: parquetSuffix, wantFormat: formatParquet,
		},
		{
			name:   "parquet with a codec",
			set:    settings{Format: formatParquet, ParquetCompressionCodec: "GZIP"},
			events: featureEvents(), wantSuffix: parquetSuffix, wantFormat: formatParquet,
		},
		{
			name:   "parquet with an unknown codec falls back to snappy",
			set:    settings{Format: formatParquet, ParquetCompressionCodec: "NOPE"},
			events: featureEvents(), wantSuffix: parquetSuffix, wantFormat: formatParquet,
		},
		{
			name:   "parquet of tracking events",
			set:    settings{Format: formatParquet},
			events: trackingEvents(), wantSuffix: parquetSuffix, wantFormat: formatParquet,
		},
		{
			name:       "parquet ignores nil and unknown events",
			set:        settings{Format: formatParquet},
			events:     append(featureEvents(), (*exporter.FeatureEvent)(nil), (*exporter.TrackingEvent)(nil)),
			wantSuffix: parquetSuffix, wantFormat: formatParquet,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "nested", "out")
			tt.set.OutputDir = dir
			writer := tt.set.writer()

			require.NoError(t, writer.Write(tt.events))

			assert.Equal(t, tt.wantFormat, writer.Format)

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			assert.Contains(t, entries[0].Name(), tt.wantSuffix)

			content, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
			require.NoError(t, err)
			assert.NotEmpty(t, content)

			if tt.wantContent != "" {
				assert.Equal(t, tt.wantContent, string(content))
			}

			if tt.wantLines > 0 {
				assert.Equal(t, tt.wantLines, countLines(content))
			}
		})
	}
}

func countLines(content []byte) int {
	lines := 0

	for _, b := range content {
		if b == '\n' {
			lines++
		}
	}

	return lines
}

func TestWriter_Write_WithoutOutputDirWritesInTheCurrentDirectory(t *testing.T) {
	// not parallel: it changes the working directory
	t.Chdir(t.TempDir())

	writer := filebatch.Writer{Filename: "here.json"}

	require.NoError(t, writer.Write(featureEvents()))

	assert.FileExists(t, "here.json")
}

func TestWriter_Write_AppendsToTheSameFile(t *testing.T) {
	t.Parallel()

	writer := filebatch.Writer{OutputDir: t.TempDir(), Filename: "same.json"}

	require.NoError(t, writer.Write(featureEvents()))
	require.NoError(t, writer.Write(featureEvents()))

	content, err := os.ReadFile(filepath.Join(writer.OutputDir, "same.json"))
	require.NoError(t, err)
	assert.Equal(t, 4, countLines(content))
}

func TestWriter_Write_Errors(t *testing.T) {
	t.Parallel()

	file := filepath.Join(t.TempDir(), "plain-file")
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))

	tests := []struct {
		name   string
		set    settings
		events []exporter.ExportableEvent
	}{
		{
			name:   "invalid filename template",
			set:    settings{OutputDir: t.TempDir(), Filename: "{{ .Nope}}"},
			events: featureEvents(),
		},
		{
			name:   "output dir under a file",
			set:    settings{OutputDir: filepath.Join(file, "dir")},
			events: featureEvents(),
		},
		{
			name:   "file in a missing directory",
			set:    settings{Filename: filepath.Join(t.TempDir(), "missing", "f.json")},
			events: featureEvents(),
		},
		{
			name:   "invalid csv template",
			set:    settings{OutputDir: t.TempDir(), Format: formatCSV, CsvTemplate: "{{ .Foo}}"},
			events: featureEvents(),
		},
		{
			name:   "parquet file in a missing directory",
			set:    settings{Format: formatParquet, Filename: filepath.Join(t.TempDir(), "missing", "f.parquet")},
			events: featureEvents(),
		},
		{
			name: "parquet feature event without a value",
			set:  settings{OutputDir: t.TempDir(), Format: formatParquet},
			events: []exporter.ExportableEvent{&exporter.FeatureEvent{
				Kind:         kindFeature,
				ContextKind:  "",
				UserKey:      "",
				CreationDate: 0,
				Key:          "",
				Variation:    "",
				Value:        nil,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			}},
		},
		{
			name:   "parquet tracking file in a missing directory",
			set:    settings{Format: formatParquet, Filename: filepath.Join(t.TempDir(), "missing", "f.parquet")},
			events: trackingEvents(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Error(t, tt.set.writer().Write(tt.events))
		})
	}
}
