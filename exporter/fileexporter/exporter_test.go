package fileexporter_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/reader"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/fileexporter"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	parquetFileSuffixPattern = "-[0-9]*\\.parquet$"
	parquetName              = "parquet"
)

type fileExportFields struct {
	Format                  string
	Filename                string
	CsvTemplate             string
	OutputDir               string
	ParquetCompressionCodec string
	EventType               string
}

type fileExportArgs struct {
	logger *slog.Logger
	events []exporter.ExportableEvent
	// flushes, when set, replaces events: one Export call per element, all inside the frozen clock of the package.
	flushes [][]exporter.ExportableEvent
}

type fileExportExpected struct {
	fileNameRegex string
	content       string
	// lines are all the lines of all the files of a row with flushes, JSON or CSV (in any order).
	lines          []string
	featureEvents  []exporter.FeatureEvent
	trackingEvents []exporter.TrackingEvent
}

type fileExportCase struct {
	setup    func(t *testing.T, fields fileExportFields)
	teardown func(t *testing.T, fields fileExportFields)
	fields   fileExportFields
	name     string
	expected fileExportExpected
	args     fileExportArgs
	wantErr  bool
	// wantFiles is the number of files in the directory; zero means one file.
	wantFiles int
}

// flushed is the input and the expected output of several flushes: the batches, their JSON and CSV lines and
// their events as a parquet file gives them back.
type flushed struct {
	batches       [][]exporter.ExportableEvent
	jsonLines     []string
	csvLines      []string
	parquetEvents []exporter.FeatureEvent
}

func runFileExportTests(t *testing.T, tests []fileExportCase) {
	t.Helper()

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runFileExportCase(t, tt)
		})
	}
}

// runFileExportCase exports the batches of the row to its directory and checks the result.
func runFileExportCase(t *testing.T, tt *fileExportCase) {
	t.Helper()

	outputDir := tt.fields.OutputDir
	if tt.fields.OutputDir == "" {
		outputDir = t.TempDir()
	}

	if tt.setup != nil {
		tt.setup(t, tt.fields)
	}

	if tt.teardown != nil {
		defer tt.teardown(t, tt.fields)
	}

	fileExp := &fileexporter.Exporter{
		Format:                  tt.fields.Format,
		OutputDir:               outputDir,
		Filename:                tt.fields.Filename,
		CsvTemplate:             tt.fields.CsvTemplate,
		ParquetCompressionCodec: tt.fields.ParquetCompressionCodec,
	}

	err := exportBatches(fileExp, tt)
	if tt.wantErr {
		assert.Error(t, err, "export method should error")

		return
	}

	require.NoError(t, err)

	assertExportedFiles(t, tt, outputDir)
}

// exportBatches exports the flushes of the row one after the other, or its events in one call, and returns the
// first error.
func exportBatches(fileExp *fileexporter.Exporter, tt *fileExportCase) error {
	batches := tt.args.flushes
	if len(batches) == 0 {
		batches = [][]exporter.ExportableEvent{tt.args.events}
	}

	for _, events := range batches {
		err := fileExp.Export(logctx.With(context.Background(), tt.args.logger), events)
		if err != nil {
			return fmt.Errorf("export: %w", err)
		}
	}

	return nil
}

// assertExportedFiles checks the directory, the file names and the content of what was exported.
func assertExportedFiles(t *testing.T, tt *fileExportCase, outputDir string) {
	t.Helper()

	// Check if the directory was created
	_, err := os.Stat(outputDir)
	require.NoError(t, err, "Output directory should exist")

	//nolint:errcheck // export directory may not exist when nothing is exported
	files, _ := os.ReadDir(outputDir)
	assert.Len(t, files, max(tt.wantFiles, 1), "Wrong number of files in %s", outputDir)

	for _, file := range files {
		assert.Regexp(t, tt.expected.fileNameRegex, file.Name(), "Invalid file name")
	}

	if len(tt.args.flushes) > 0 {
		assertFlushedEvents(t, tt.fields.Format, outputDir, files, &tt.expected)

		return
	}

	require.NotEmpty(t, files)

	assertExportOutput(
		t,
		tt.fields.Format,
		tt.fields.EventType,
		outputDir+"/"+files[0].Name(),
		tt.expected.content,
		tt.expected.featureEvents,
		tt.expected.trackingEvents,
	)
}

// flushedEvents returns count batches of perFlush events each.
func flushedEvents(count, perFlush int) flushed {
	csvTemplate := exporter.ParseTemplate("csv", exporter.DefaultCsvTemplate, exporter.DefaultCsvTemplate)
	out := flushed{
		batches:       make([][]exporter.ExportableEvent, 0, count),
		jsonLines:     make([]string, 0, count*perFlush),
		csvLines:      make([]string, 0, count*perFlush),
		parquetEvents: make([]exporter.FeatureEvent, 0, count*perFlush),
	}

	for flush := range count {
		batch := make([]exporter.ExportableEvent, 0, perFlush)

		for i := range perFlush {
			event := &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  "user",
				UserKey:      fmt.Sprintf("flush%d-user%d", flush, i),
				CreationDate: 1617970547,
				Key:          "my-flag",
				Variation:    "enabled",
				Value:        "v",
				Source:       fixtures.SourceServer,
				Default:      false,
				Version:      "",
				Metadata:     nil,
			}

			//nolint:errcheck // controlled fixture event formatting in test
			jsonLine, _ := event.FormatInJSON()
			//nolint:errcheck // controlled fixture event formatting in test
			csvLine, _ := event.FormatInCSV(csvTemplate)

			batch = append(batch, event)
			out.jsonLines = append(out.jsonLines, strings.TrimSuffix(string(jsonLine), "\n"))
			out.csvLines = append(out.csvLines, strings.TrimSuffix(string(csvLine), "\n"))
			out.parquetEvents = append(out.parquetEvents, exporter.FeatureEvent{
				Kind:         event.Kind,
				ContextKind:  event.ContextKind,
				UserKey:      event.UserKey,
				CreationDate: event.CreationDate,
				Key:          event.Key,
				Variation:    event.Variation,
				Value:        `"v"`,
				Source:       event.Source,
				Metadata:     map[string]any{},
				Default:      false,
				Version:      "",
			})
		}

		out.batches = append(out.batches, batch)
	}

	return out
}

// assertFlushedEvents checks that every event of every flush is in exactly one of the files, once.
func assertFlushedEvents(
	t *testing.T,
	format, dir string,
	files []os.DirEntry,
	want *fileExportExpected,
) {
	t.Helper()

	var (
		gotLines   []string
		gotParquet []exporter.FeatureEvent
	)

	for _, file := range files {
		filePath := filepath.Join(dir, file.Name())

		if format == parquetName {
			gotParquet = append(gotParquet, readParquetFeatureEvents(t, filePath)...)

			continue
		}

		content, err := os.ReadFile(filePath)
		require.NoError(t, err)

		gotLines = append(gotLines, strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")...)
	}

	if format == parquetName {
		assert.ElementsMatch(t, want.featureEvents, gotParquet, "events lost or duplicated")

		return
	}

	assert.ElementsMatch(t, want.lines, gotLines, "events lost or duplicated")
}

func TestFile_Export(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()

	flushes := flushedEvents(5, 3)
	discard := slog.New(slog.DiscardHandler)

	runFileExportTests(t, []fileExportCase{
		{
			name:   "5 json flushes in one second give 5 files",
			fields: fileExportFields{},
			args:   fileExportArgs{logger: discard, flushes: flushes.batches},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + fixtures.JSONFileSuffixPattern,
				lines:         flushes.jsonLines,
			},
			wantFiles: 5,
		},
		{
			name:   "5 json flushes in one second with the timestamp in the template give 5 files",
			fields: fileExportFields{Filename: "out-{{ .Timestamp}}.{{ .Format}}"},
			args:   fileExportArgs{logger: discard, flushes: flushes.batches},
			expected: fileExportExpected{
				fileNameRegex: `^out-[0-9]{25}\.json$`,
				lines:         flushes.jsonLines,
			},
			wantFiles: 5,
		},
		{
			name:   "5 json flushes in one second without the timestamp in the template append to 1 file",
			fields: fileExportFields{Filename: "all.{{ .Format}}"},
			args:   fileExportArgs{logger: discard, flushes: flushes.batches},
			expected: fileExportExpected{
				fileNameRegex: `^all\.json$`,
				lines:         flushes.jsonLines,
			},
			wantFiles: 1,
		},
		{
			name:   "5 csv flushes in one second give 5 files",
			fields: fileExportFields{Format: protocol.FormatCSV},
			args:   fileExportArgs{logger: discard, flushes: flushes.batches},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.csv",
				lines:         flushes.csvLines,
			},
			wantFiles: 5,
		},
		{
			name: "5 parquet flushes in one second give 5 files and lose no event",
			fields: fileExportFields{
				Format:                  parquetName,
				ParquetCompressionCodec: parquet.CompressionCodec_SNAPPY.String(),
			},
			args: fileExportArgs{logger: discard, flushes: flushes.batches},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + parquetFileSuffixPattern,
				featureEvents: flushes.parquetEvents,
			},
			wantFiles: 5,
		},
		{
			name:    "all default json",
			wantErr: false,
			fields:  fileExportFields{},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + fixtures.JSONFileSuffixPattern,
				content:       fixtures.AllDefaultJSONPath,
			},
		},
		{
			name:    "all default csv",
			wantErr: false,
			fields: fileExportFields{
				Format: protocol.FormatCSV,
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.csv",
				content:       "./testdata/all_default.csv",
			},
		},
		{
			name:    "all default parquet",
			wantErr: false,
			fields: fileExportFields{
				Format:                  parquetName,
				ParquetCompressionCodec: parquet.CompressionCodec_SNAPPY.String(),
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Metadata:     map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest},
						Version:      "",
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + parquetFileSuffixPattern,
				featureEvents: []exporter.FeatureEvent{
					{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        `"YO"`,
						Default:      false,
						Source:       fixtures.SourceServer,
						Metadata:     map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest},
						Version:      "",
					},
					{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        `"YO2"`,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     map[string]any{},
					},
				},
			},
		},
	})
}

func TestFile_Export_FormatsAndEvents(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()
	runFileExportTests(t, []fileExportCase{
		{
			name:    "all default parquet tracking events",
			wantErr: false,
			fields: fileExportFields{
				Format:                  parquetName,
				ParquetCompressionCodec: parquet.CompressionCodec_SNAPPY.String(),
				Filename:                "tracking-{{ .Hostname}}-{{ .Timestamp}}.parquet",
				EventType:               "tracking",
			},
			args: fileExportArgs{

				events: []exporter.ExportableEvent{
					&exporter.TrackingEvent{
						Kind:              fixtures.KindFeature,
						ContextKind:       "anonymous",
						UserKey:           fixtures.PlaceholderXxx,
						CreationDate:      1617970547,
						Key:               "what-ever-you-want",
						EvaluationContext: ffcontext.NewEvaluationContext("xxx-xxx-xxx").ToMap(),
						TrackingDetails:   map[string]any{"foo": "bar"},
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: "^tracking-" + hostname + parquetFileSuffixPattern,
				trackingEvents: []exporter.TrackingEvent{
					{
						Kind:              fixtures.KindFeature,
						ContextKind:       "anonymous",
						UserKey:           fixtures.PlaceholderXxx,
						CreationDate:      1617970547,
						Key:               "what-ever-you-want",
						EvaluationContext: ffcontext.NewEvaluationContext("xxx-xxx-xxx").ToMap(),
						TrackingDetails:   map[string]any{"foo": "bar"},
					},
				},
			},
		},
		{
			name:    "custom CSV format",
			wantErr: false,
			fields: fileExportFields{
				Format:      protocol.FormatCSV,
				CsvTemplate: "{{ .Kind}};{{ .ContextKind}}\n",
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.csv",
				content:       "./testdata/custom_csv_format.csv",
			},
		},
		{
			name:    "complex parquet value",
			wantErr: false,
			fields: fileExportFields{
				Format:                  parquetName,
				ParquetCompressionCodec: parquet.CompressionCodec_UNCOMPRESSED.String(),
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value: map[string]any{
							"string": "string",
							"bool":   true,
							"float":  1.23,
							"int":    1,
						},
						Default:  false,
						Source:   fixtures.SourceServer,
						Metadata: map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest},
						Version:  "",
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + parquetFileSuffixPattern,
				featureEvents: []exporter.FeatureEvent{
					{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        `{"bool":true,"float":1.23,"int":1,"string":"string"}`,
						Default:      false,
						Source:       fixtures.SourceServer,
						Metadata:     map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest},
						Version:      "",
					},
				},
			},
		},
		{
			name:    "custom file name",
			wantErr: false,
			fields: fileExportFields{
				Format:   protocol.FormatJSON,
				Filename: "{{ .Format}}-test-{{ .Timestamp}}",
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: "^json-test-[0-9]*$",
				content:       "./testdata/custom_file_name.json",
			},
		},
	})
}

func TestFile_Export_InvalidFormatAndTemplates(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()
	runFileExportTests(t, []fileExportCase{
		{
			name:    "invalid format",
			wantErr: false,
			fields: fileExportFields{
				Format: fixtures.PlaceholderXxx,
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.xxx$",
				content:       fixtures.AllDefaultJSONPath,
			},
		},
		{
			name:    "invalid filename template",
			wantErr: true,
			fields: fileExportFields{
				Filename: "{{ .InvalidField}}",
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
		},
		{
			name:    "invalid csv formatter",
			wantErr: true,
			fields: fileExportFields{
				Format:      protocol.FormatCSV,
				CsvTemplate: "{{ .Foo}}",
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
		},
	})
}

func TestFile_Export_OutputDir(t *testing.T) {
	t.Parallel()

	tempDir := t.TempDir()
	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()
	runFileExportTests(t, []fileExportCase{
		{
			name:    "non-existent outputdir",
			wantErr: false,
			fields: fileExportFields{
				OutputDir: filepath.Join(tempDir, "non-existent-dir"),
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + fixtures.JSONFileSuffixPattern,
				content:       fixtures.AllDefaultJSONPath,
			},
		},
		{
			name:    "outputdir with invalid permissions",
			wantErr: true,
			fields: fileExportFields{
				Format:    parquetName,
				OutputDir: filepath.Join(tempDir, "invalid-permissions-dir"),
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
			setup: func(t *testing.T, fields fileExportFields) {
				t.Helper()
				// Unix permission bits (Chmod 0000) do not restrict directory writes
				// on Windows, so the export would not fail there.
				if runtime.GOOS == "windows" {
					t.Skip("directory permissions are not enforced the same way on Windows")
				}

				err := os.MkdirAll(fields.OutputDir, 0o750)
				require.NoError(t, err)
				err = os.Chmod(fields.OutputDir, 0o000) // Remove all permissions
				assert.NoError(t, err)
			},
			teardown: func(t *testing.T, fields fileExportFields) {
				t.Helper()

				err := os.Chmod(fields.OutputDir, 0o755) // Restore permissions for cleanup
				assert.NoError(t, err)
			},
		},
		{
			name:    "outputdir with invalid parent folder",
			wantErr: true,
			fields: fileExportFields{
				Format:    parquetName,
				OutputDir: filepath.Join(tempDir, "invalid-parent", "invalid-parent-dir"),
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
			setup: func(t *testing.T, fields fileExportFields) {
				t.Helper()
				// Unix permission bits (Chmod 0000) do not restrict directory writes
				// on Windows, so the export would not fail there.
				if runtime.GOOS == "windows" {
					t.Skip("directory permissions are not enforced the same way on Windows")
				}
				// Only the dedicated parent of this case loses its permissions, the other
				// cases of this table run in parallel in sibling directories of tempDir.
				parent := filepath.Dir(fields.OutputDir)
				err := os.MkdirAll(parent, 0o750)
				require.NoError(t, err)
				err = os.Chmod(parent, 0o000) // Remove all permissions
				assert.NoError(t, err)
			},
			teardown: func(t *testing.T, fields fileExportFields) {
				t.Helper()

				err := os.Chmod(filepath.Dir(fields.OutputDir), 0o755) // Restore permissions for cleanup
				assert.NoError(t, err)
			},
		},
		{
			name:    "outputdir with trailing slash",
			wantErr: false,
			fields: fileExportFields{
				Format:    protocol.FormatJSON,
				OutputDir: filepath.Join(tempDir, "dir-with-trailing-slash") + "/",
			},
			args: fileExportArgs{
				events: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: fileExportExpected{
				fileNameRegex: fixtures.FlagVariationPrefixPattern + hostname + fixtures.JSONFileSuffixPattern,
				content:       fixtures.AllDefaultJSONPath,
			},
		},
	})
}

// readParquetFeatureEvents reads the parquet file at filePath and returns the
// FeatureEvent records it contains.
func readParquetFeatureEvents(t *testing.T, filePath string) []exporter.FeatureEvent {
	t.Helper()

	fr, err := local.NewLocalFileReader(filePath)
	require.NoError(t, err)

	defer func() { assert.NoError(t, fr.Close()) }()

	parquetReader, err := reader.NewParquetReader(fr, new(exporter.FeatureEvent), int64(runtime.NumCPU()))
	require.NoError(t, err)

	defer parquetReader.ReadStop()

	gotFeatureEvents := make([]exporter.FeatureEvent, parquetReader.GetNumRows())
	err = parquetReader.Read(&gotFeatureEvents)
	assert.NoError(t, err)

	return gotFeatureEvents
}

// readParquetTrackingEvents reads the parquet file at filePath and returns the
// TrackingEvent records it contains.
func readParquetTrackingEvents(t *testing.T, filePath string) []exporter.TrackingEvent {
	t.Helper()

	fr, err := local.NewLocalFileReader(filePath)
	require.NoError(t, err)

	defer func() { assert.NoError(t, fr.Close()) }()

	parquetReader, err := reader.NewParquetReader(fr, new(exporter.TrackingEvent), int64(runtime.NumCPU()))
	require.NoError(t, err)

	defer parquetReader.ReadStop()

	gotTrackingEvents := make([]exporter.TrackingEvent, parquetReader.GetNumRows())
	err = parquetReader.Read(&gotTrackingEvents)
	assert.NoError(t, err)

	return gotTrackingEvents
}

// assertExportOutput validates the exported file. Parquet output is decoded and
// compared against the expected feature or tracking events depending on the
// event type; any other format is compared byte-for-byte against the expected
// content file.
func assertExportOutput(
	t *testing.T,
	format, eventType, filePath, expectedContentPath string,
	expectedFeatureEvents []exporter.FeatureEvent,
	expectedTrackingEvents []exporter.TrackingEvent,
) {
	t.Helper()

	if format == parquetName {
		if eventType == "tracking" {
			assert.ElementsMatch(t, expectedTrackingEvents, readParquetTrackingEvents(t, filePath))

			return
		}

		assert.ElementsMatch(t, expectedFeatureEvents, readParquetFeatureEvents(t, filePath))

		return
	}

	expectedContent, err := os.ReadFile(expectedContentPath)
	require.NoError(t, err)
	gotContent, err := os.ReadFile(filePath)
	require.NoError(t, err)
	assert.Equal(
		t,
		string(expectedContent),
		string(gotContent),
		"Wrong content in the output file",
	)
}

func TestFile_IsBulk(t *testing.T) {
	t.Parallel()

	e := fileexporter.Exporter{}
	assert.True(t, e.IsBulk(), "the exporter is a bulk exporter")
}

func TestExportWithoutOutputDir(t *testing.T) {
	t.Parallel()

	featureEvents := []exporter.ExportableEvent{
		&exporter.FeatureEvent{
			Kind:         fixtures.KindFeature,
			ContextKind:  fixtures.UserKeyAnonymous,
			UserKey:      fixtures.UserKeyABCD,
			CreationDate: 1617970547,
			Key:          fixtures.UserKeyRandom,
			Variation:    fixtures.VariationDefault,
			Value:        "YO",
			Default:      false,
			Source:       fixtures.SourceServer,
			Version:      "",
			Metadata:     nil,
		},
	}

	filePrefix := "test-flag-variation-EXAMPLE-"
	e := fileexporter.Exporter{
		Format:   protocol.FormatJSON,
		Filename: filePrefix + "{{ .Timestamp}}.{{ .Format}}",
	}
	err := e.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), featureEvents)
	require.NoError(t, err)

	// check that a file exist
	files, err := os.ReadDir("./")
	require.NoError(t, err)

	countFileWithPrefix := 0

	for _, file := range files {
		if strings.HasPrefix(file.Name(), filePrefix) {
			countFileWithPrefix++
			removeErr := os.Remove(path.Clean(file.Name()))
			require.NoError(t, removeErr)
		}
	}

	assert.Positive(t, countFileWithPrefix, "At least one file should have been created")
}

// TestFile_Export_SettingsChangeBetweenCalls checks that one exporter, whose settings change between calls, names
// and fills its files as a new exporter with the same settings does.
func TestFile_Export_SettingsChangeBetweenCalls(t *testing.T) {
	t.Parallel()

	type step struct {
		dir, filename, format, csv, codec string
	}

	steps := []step{
		{dir: "a", filename: "one.json"},
		{dir: "b", filename: "two.csv", format: protocol.FormatCSV, csv: "{{ .Key }}\n"},
		{dir: "b", filename: "three.csv", format: protocol.FormatCSV, csv: "{{ .UserKey }};{{ .Value }}\n"},
		{dir: "c", filename: "four.parquet", format: parquetName, codec: "GZIP"},
		{dir: "c", filename: "five.parquet", format: parquetName, codec: "SNAPPY"},
		{dir: "d", filename: "six.json", format: protocol.FormatJSON},
	}

	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))
	events := []exporter.ExportableEvent{&exporter.FeatureEvent{
		Kind: "feature", ContextKind: "user", Key: fixtures.UserKeyRandom, Source: "SERVER", UserKey: "u1",
		CreationDate: 1617970547, Variation: "A", Value: "YO", Default: false, Version: "", Metadata: nil,
	}}

	reuseRoot, freshRoot := t.TempDir(), t.TempDir()
	reused := &fileexporter.Exporter{}

	for _, entry := range steps {
		fresh := &fileexporter.Exporter{
			OutputDir: filepath.Join(freshRoot, entry.dir), Filename: entry.filename, Format: entry.format,
			CsvTemplate: entry.csv, ParquetCompressionCodec: entry.codec,
		}

		require.NoError(t, fresh.Export(ctx, events))

		reused.OutputDir = filepath.Join(reuseRoot, entry.dir)
		reused.Filename, reused.Format = entry.filename, entry.format
		reused.CsvTemplate, reused.ParquetCompressionCodec = entry.csv, entry.codec

		require.NoError(t, reused.Export(ctx, events))
	}

	for _, entry := range steps {
		want, err := os.ReadFile(filepath.Join(freshRoot, entry.dir, entry.filename))
		require.NoError(t, err)

		got, err := os.ReadFile(filepath.Join(reuseRoot, entry.dir, entry.filename))
		require.NoError(t, err, "the file has the name of its call")

		if entry.format != parquetName {
			assert.Equal(t, string(want), string(got), entry.filename)
		}
	}
}
