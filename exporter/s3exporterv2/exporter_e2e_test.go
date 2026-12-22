//go:build docker

package s3exporterv2_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/reader"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/s3exporterv2"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	formatJSON            = "json"
	jsonFileSuffixPattern = `-[0-9]+\.json$`
)

// e2eExportCase is a row of TestE2E_Export.
type e2eExportCase struct {
	check        func(t *testing.T, content []byte, nbEvents int)
	name         string
	format       string
	s3Path       string
	filename     string
	csvTemplate  string
	wantKeyRegex string
	// batches, when set, replaces nbEvents: one Export call per batch, all inside the frozen clock of the package.
	batches [][]exporter.ExportableEvent
	// wantLines are all the lines of all the objects of a row with batches (in any order).
	wantLines []string
	nbEvents  int
	wantKeys  int
}

func events(n int) []exporter.ExportableEvent {
	res := make([]exporter.ExportableEvent, 0, n)
	for i := range n {
		res = append(res, &exporter.FeatureEvent{
			Kind:         "feature",
			ContextKind:  "user",
			UserKey:      fmt.Sprintf(fixtures.UserKeyFormat, i),
			CreationDate: int64(1617970547 + i),
			Key:          fixtures.FlagKeyMy,
			Variation:    fixtures.VariationEnabled,
			Value:        fmt.Sprintf("value-%d", i),
			Default:      false,
			Source:       "SERVER",
			Version:      "",
			Metadata:     nil,
		})
	}

	return res
}

// flushedEvents returns flushes batches of perFlush events with different user keys, and their JSON lines.
func flushedEvents(flushes, perFlush int) ([][]exporter.ExportableEvent, []string) {
	batches := make([][]exporter.ExportableEvent, 0, flushes)
	lines := make([]string, 0, flushes*perFlush)

	for flush := range flushes {
		batch := make([]exporter.ExportableEvent, 0, perFlush)

		for i := range perFlush {
			event := &exporter.FeatureEvent{
				Kind: "feature", ContextKind: "user", Key: fixtures.FlagKeyMy, Source: "SERVER",
				UserKey: fmt.Sprintf("flush%d-user%d", flush, i), CreationDate: 1617970547,
				Variation: "",
				Value:     nil,
				Default:   false,
				Version:   "",
				Metadata:  nil,
			}
			//nolint:errcheck // controlled fixture event formatting in test
			line, _ := event.FormatInJSON()

			batch = append(batch, event)
			lines = append(lines, strings.TrimSuffix(string(line), "\n"))
		}

		batches = append(batches, batch)
	}

	return batches, lines
}

func TestE2E_Export(t *testing.T) {
	t.Parallel()
	srv := gopherstack.Connect(t)
	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()

	flushes, flushLines := flushedEvents(6, 3)

	tests := []e2eExportCase{
		{
			name: "6 flushes in one second with the default name give 6 objects", format: formatJSON,
			s3Path:  "flushes/default",
			batches: flushes, wantLines: flushLines, wantKeys: 6,
			wantKeyRegex: "^flushes/default/flag-variation-" + regexp.QuoteMeta(hostname) + jsonFileSuffixPattern,
		},
		{
			name: "6 flushes in one second with the timestamp in the filename give 6 objects", format: formatJSON,
			s3Path: "flushes/custom", filename: "c-{{ .Timestamp }}.{{ .Format }}",
			batches: flushes, wantLines: flushLines, wantKeys: 6,
			wantKeyRegex: `^flushes/custom/c-[0-9]{25}\.json$`,
		},
		{
			name: "json default format", format: "", s3Path: "exports/json", nbEvents: 3, wantKeys: 1,
			wantKeyRegex: "^exports/json/flag-variation-" + regexp.QuoteMeta(hostname) + jsonFileSuffixPattern,
			check:        checkJSON,
		},
		{
			name: "json explicit with custom filename", format: "JSON", s3Path: "a/b/c", nbEvents: 5, wantKeys: 1,
			filename:     "custom-{{ .Hostname }}-{{ .Timestamp }}.{{ .Format }}",
			wantKeyRegex: "^a/b/c/custom-" + regexp.QuoteMeta(hostname) + jsonFileSuffixPattern,
			check:        checkJSON,
		},
		{
			name: "empty S3Path gives a key with no directory", format: formatJSON, s3Path: "", nbEvents: 1,
			wantKeys:     1,
			wantKeyRegex: "^flag-variation-" + regexp.QuoteMeta(hostname) + jsonFileSuffixPattern,
			check:        checkJSON,
		},
		{
			name: "csv default template", format: "csv", s3Path: "exports/csv", nbEvents: 4, wantKeys: 1,
			wantKeyRegex: "^exports/csv/flag-variation-" + regexp.QuoteMeta(hostname) + `-[0-9]+\.csv$`,
			check: func(t *testing.T, content []byte, n int) {
				t.Helper()

				lines := strings.Split(strings.TrimSpace(string(content)), "\n")
				require.Len(t, lines, n)

				for i, line := range lines {
					assert.Equal(
						t,
						fmt.Sprintf(
							"feature;user;user-%d;%d;my-flag;enabled;value-%d;false;SERVER",
							i,
							1617970547+i,
							i,
						),
						line,
					)
				}
			},
		},
		{
			name: "csv custom template and fixed filename", format: "csv", s3Path: "exports/csv2", nbEvents: 2,
			wantKeys: 1,
			filename: "fixed.csv", csvTemplate: "{{ .UserKey }},{{ .Key }},{{ .Value }}\n",
			wantKeyRegex: "^exports/csv2/fixed.csv$",
			check: func(t *testing.T, content []byte, _ int) {
				t.Helper()
				assert.Equal(t, "user-0,my-flag,value-0\nuser-1,my-flag,value-1\n", string(content))
			},
		},
		{
			name: "parquet", format: usageParquet, s3Path: "exports/parquet", nbEvents: 6, wantKeys: 1,
			wantKeyRegex: "^exports/parquet/flag-variation-" + regexp.QuoteMeta(hostname) + `-[0-9]+\.parquet$`,
			check: func(t *testing.T, content []byte, count int) {
				t.Helper()
				f := filepath.Join(t.TempDir(), "out.parquet")
				require.NoError(t, os.WriteFile(f, content, 0o600))
				fileReader, err := local.NewLocalFileReader(f)
				require.NoError(t, err)

				//nolint:errcheck // best-effort cleanup in defer
				defer func() { _ = fileReader.Close() }()

				parquetReader, err := reader.NewParquetReader(
					fileReader,
					new(exporter.FeatureEvent),
					int64(runtime.NumCPU()),
				)
				require.NoError(t, err)

				defer parquetReader.ReadStop()

				require.Equal(t, int64(count), parquetReader.GetNumRows())
				got := make([]exporter.FeatureEvent, parquetReader.GetNumRows())
				require.NoError(t, parquetReader.Read(&got))

				for i := range got {
					event := &got[i]
					assert.Equal(t, fmt.Sprintf(fixtures.UserKeyFormat, i), event.UserKey)
					assert.Equal(t, fixtures.FlagKeyMy, event.Key)
					assert.Equal(t, fmt.Sprintf(`"value-%d"`, i), event.Value) // parquet stores the JSON encoding
					assert.Equal(t, fixtures.VariationEnabled, event.Variation)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runE2EExport(t, srv, &tt)
		})
	}
}

// runE2EExport exports the events of the row to a new bucket and checks the keys and the objects.
func runE2EExport(t *testing.T, srv *gopherstack.Server, tt *e2eExportCase) {
	t.Helper()

	bucket := srv.CreateBucket(t, "exp")
	cfg := srv.MustAwsConfig(t)
	exp := &s3exporterv2.Exporter{
		Bucket: bucket, AwsConfig: &cfg, Format: tt.format, S3Path: tt.s3Path,
		Filename: tt.filename, CsvTemplate: tt.csvTemplate,
	}

	batches := tt.batches
	if len(batches) == 0 {
		batches = [][]exporter.ExportableEvent{events(tt.nbEvents)}
	}

	for _, batch := range batches {
		require.NoError(t, exp.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), batch))
	}

	keys := srv.ListKeys(t, bucket, "")
	require.Len(t, keys, tt.wantKeys, "keys: %v", keys)

	for _, key := range keys {
		assert.Regexp(t, tt.wantKeyRegex, key)
	}

	if len(tt.batches) > 0 {
		got := make([]string, 0, len(tt.wantLines))

		for _, key := range keys {
			got = append(got, strings.Split(strings.TrimSpace(string(srv.GetObject(t, bucket, key))), "\n")...)
		}

		assert.ElementsMatch(t, tt.wantLines, got, "events lost or duplicated")

		return
	}

	tt.check(t, srv.GetObject(t, bucket, keys[0]), tt.nbEvents)
}

func checkJSON(t *testing.T, content []byte, n int) {
	t.Helper()

	lines := strings.Split(strings.TrimSpace(string(content)), "\n")
	require.Len(t, lines, n)

	for i, l := range lines {
		var e *exporter.FeatureEvent
		require.NoError(t, json.Unmarshal([]byte(l), &e, jsonkit.Lenient()))
		assert.Equal(t, fmt.Sprintf(fixtures.UserKeyFormat, i), e.UserKey)
		assert.Equal(t, fixtures.FlagKeyMy, e.Key)
		assert.Equal(t, fmt.Sprintf("value-%d", i), e.Value)
		assert.Equal(t, fixtures.VariationEnabled, e.Variation)
	}
}

func TestE2E_Export_Errors(t *testing.T) {
	t.Parallel()
	srv := gopherstack.Connect(t)

	tests := []struct {
		name    string
		bucket  func(t *testing.T) string
		wantErr string
	}{
		{
			name: "missing bucket",
			bucket: func(t *testing.T) string {
				t.Helper()

				return gopherstack.UniqueName(t, "nobucket")
			},
			wantErr: "NoSuchBucket: The specified bucket does not exist.",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := srv.MustAwsConfig(t)
			e := &s3exporterv2.Exporter{Bucket: tt.bucket(t), AwsConfig: &cfg, S3Path: "x"}
			require.ErrorContains(
				t,
				e.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), events(1)),
				tt.wantErr,
			)
		})
	}
}

func TestE2E_Export_EachCallCreatesAFile(t *testing.T) {
	t.Parallel()
	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "multi")
	cfg := srv.MustAwsConfig(t)
	e := &s3exporterv2.Exporter{Bucket: bucket, AwsConfig: &cfg, S3Path: "p"}
	// distinct fixed names keep the keys of this test exact
	for _, name := range []string{"one.json", "two.json", "three.json"} {
		e.Filename = name
		require.NoError(t, e.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), events(2)))
	}

	assert.ElementsMatch(t, []string{"p/one.json", "p/two.json", "p/three.json"}, srv.ListKeys(t, bucket, "p/"))
}
