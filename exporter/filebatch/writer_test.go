package filebatch_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/reader"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	kindFeature     = "feature"
	kindTracking    = "tracking"
	kindUsage       = "usage"
	userABCD        = "abcd"
	randomKey       = "random-key"
	parquetSuffix   = ".parquet"
	formatJSON      = "json"
	formatCSV       = "csv"
	formatParquet   = "parquet"
	sourceServer    = "SERVER"
	suffixCSV       = ".csv"
	prefixVariation = "flag-variation-"
)

// settings are the fields of a writer that a row sets: a table cannot hold the writer itself, it holds a lock.
type settings struct {
	OutputDir               string
	Format                  string
	Filename                string
	CsvTemplate             string
	ParquetCompressionCodec string
}

// panickingEvent is an event whose formatters panic, like a formatter with a bug.
type panickingEvent struct {
	*exporter.FeatureEvent
}

func (s *settings) writer() *filebatch.Writer {
	return &filebatch.Writer{
		Format: s.Format, OutputDir: s.OutputDir, Filename: s.Filename, CsvTemplate: s.CsvTemplate,
		ParquetCompressionCodec: s.ParquetCompressionCodec,
	}
}

func featureEvents() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{
		&exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: "anonymousUser", UserKey: userABCD, CreationDate: 1617970547,
			Key: randomKey, Variation: "Default", Value: "YO", Source: sourceServer,
			Default:  false,
			Version:  "",
			Metadata: nil,
		},
		&exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: "anonymousUser", UserKey: "efgh", CreationDate: 1617970701,
			Key: randomKey, Variation: "Default", Value: "YO2", Source: sourceServer,
			Default:  false,
			Version:  "",
			Metadata: nil,
		},
	}
}

func trackingEvents() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{
		&exporter.TrackingEvent{
			Kind: kindTracking, ContextKind: "user", UserKey: userABCD, CreationDate: 1617970547,
			Key: randomKey, EvaluationContext: map[string]any{"id": userABCD},
			TrackingDetails: map[string]any{"event": "click"},
		},
	}
}

// usageStamp is the text of an instant of a usage record: RFC 3339 in UTC, to the millisecond.
func usageStamp(at time.Time) string { return at.UTC().Format("2006-01-02T15:04:05.000Z07:00") }

func usageEvents() []exporter.ExportableEvent {
	used := clocktest.Instant()

	return []exporter.ExportableEvent{
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "tenant",
			Key:         "flag-a",
			Count:       5,
			LastUsed:    used.Add(42 * time.Second),
			WindowStart: used,
			WindowEnd:   used.Add(time.Minute),
		}),
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "tenant",
			Key:         "flag-b",
			Count:       1,
			LastUsed:    used.Add(3 * time.Second),
			WindowStart: used,
			WindowEnd:   used.Add(time.Minute),
		}),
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
			wantSuffix: suffixCSV, wantLines: 2, wantFormat: formatCSV,
		},
		{
			name:       "csv with a template",
			set:        settings{Format: formatCSV, CsvTemplate: "{{ .UserKey}};{{ .Key}}\n"},
			events:     featureEvents(),
			wantSuffix: suffixCSV, wantFormat: formatCSV, wantContent: "abcd;random-key\nefgh;random-key\n",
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
			name:   "parquet of usage records",
			set:    settings{Format: formatParquet},
			events: usageEvents(), wantSuffix: parquetSuffix, wantFormat: formatParquet,
		},
		{
			name:       "json of usage records",
			events:     usageEvents(),
			wantSuffix: ".json",
			wantLines:  2,
			wantFormat: formatJSON,
		},
		{
			name: "csv of usage records", set: settings{
				Format:      formatCSV,
				CsvTemplate: "{{ .Kind}};{{ .FlagSet}};{{ .Key}};{{ .Count}};{{ .LastUsed}};{{ .WindowEnd}}\n",
			},
			events: usageEvents(), wantSuffix: suffixCSV, wantFormat: formatCSV,
			wantContent: "usage;tenant;flag-a;5;" + usageStamp(clocktest.Instant().Add(42*time.Second)) + ";" +
				usageStamp(clocktest.Instant().Add(time.Minute)) + "\n" +
				"usage;tenant;flag-b;1;" + usageStamp(clocktest.Instant().Add(3*time.Second)) + ";" +
				usageStamp(clocktest.Instant().Add(time.Minute)) + "\n",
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
			name:   "parquet usage file in a missing directory",
			set:    settings{Format: formatParquet, Filename: filepath.Join(t.TempDir(), "missing", "f.parquet")},
			events: usageEvents(),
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

// The usage records come back from the Parquet file with every column as written.
func TestWriter_Write_ParquetUsageRoundTrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writer := filebatch.Writer{OutputDir: dir, Filename: "usage.parquet", Format: formatParquet}

	require.NoError(t, writer.Write(usageEvents()))

	file, err := local.NewLocalFileReader(filepath.Join(dir, "usage.parquet"))
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = file.Close() }()

	rows, err := reader.NewParquetReader(file, new(exporter.UsageEvent), 1)
	require.NoError(t, err)

	defer rows.ReadStop()

	got := make([]exporter.UsageEvent, int(rows.GetNumRows()))
	require.NoError(t, rows.Read(&got))

	want := make([]exporter.UsageEvent, 0, len(usageEvents()))
	for _, event := range usageEvents() {
		usageEvent, ok := event.(*exporter.UsageEvent)
		require.True(t, ok)

		want = append(want, *usageEvent)
	}

	assert.Equal(t, want, got)
}

// Without a template of the operator a usage batch is named flag-usage-... and written with the usage CSV template; a
// feature batch keeps its own. The writer chooses both from the first event.
func TestWriter_Write_DefaultsOfTheEventKind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantPrefix   string
		wantFirstCSV string
		events       []exporter.ExportableEvent
	}{
		{
			name: kindUsage, events: usageEvents(), wantPrefix: "flag-usage-",
			wantFirstCSV: "usage;tenant;flag-a;5;",
		},
		{
			name: kindFeature, events: featureEvents(), wantPrefix: prefixVariation,
			wantFirstCSV: "feature;anonymousUser;abcd;1617970547;random-key;",
		},
		{
			name: kindTracking, events: trackingEvents(), wantPrefix: prefixVariation,
			wantFirstCSV: "tracking;user;abcd;1617970547;random-key\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			writer := filebatch.Writer{OutputDir: dir, Format: formatCSV}

			require.NoError(t, writer.Write(tt.events))

			files, err := filepath.Glob(filepath.Join(dir, tt.wantPrefix+"*"+suffixCSV))
			require.NoError(t, err)
			require.Len(t, files, 1)

			content, err := os.ReadFile(files[0])
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(string(content), tt.wantFirstCSV), string(content))
		})
	}
}

// WriteIn returns the file that it wrote, also when the directory holds an older file.
func TestWriter_WriteIn_ReturnsTheWrittenFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a-older.json"), []byte("old\n"), 0o600))

	writer := filebatch.Writer{Filename: "new.json"}

	written, err := writer.WriteIn(dir, featureEvents())
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(dir, "new.json"), written)

	content, err := os.ReadFile(written)
	require.NoError(t, err)
	assert.Equal(t, 2, countLines(content))

	again, err := writer.WritePath(featureEvents())
	require.NoError(t, err)
	assert.Equal(t, "new.json", again, "without a directory the file is in the current directory")
	require.NoError(t, os.Remove(again))
}

// One writer that serves batches of two kinds gives each batch what a fresh writer gives it: the defaults come from
// the kind of the batch, not from the first batch that the writer saw.
func TestWriter_Write_ReusedWriterKeepsTheDefaultsOfEachKind(t *testing.T) {
	t.Parallel()

	batches := []struct {
		name   string
		events func() []exporter.ExportableEvent
		prefix string
	}{
		{kindFeature, featureEvents, prefixVariation},
		{kindUsage, usageEvents, "flag-usage-"},
		{"feature again", featureEvents, prefixVariation},
	}

	for _, format := range []string{formatJSON, formatCSV} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()

			reusedDir := t.TempDir()
			reused := filebatch.Writer{OutputDir: reusedDir, Format: format}

			for _, batch := range batches {
				freshDir := t.TempDir()
				fresh := filebatch.Writer{OutputDir: freshDir, Format: format}

				reusedPath, err := reused.WritePath(batch.events())
				require.NoError(t, err, batch.name)

				freshPath, err := fresh.WritePath(batch.events())
				require.NoError(t, err, batch.name)

				assert.True(t, strings.HasPrefix(filepath.Base(reusedPath), batch.prefix), batch.name)
				assert.True(t, strings.HasPrefix(filepath.Base(freshPath), batch.prefix), batch.name)

				got, err := os.ReadFile(reusedPath)
				require.NoError(t, err)

				want, err := os.ReadFile(freshPath)
				require.NoError(t, err)
				assert.Equal(t, string(want), string(got), batch.name)
			}
		})
	}
}

func (panickingEvent) FormatInJSON() ([]byte, error) { panic("formatter bug") }

func (panickingEvent) FormatInCSV(*template.Template) ([]byte, error) { panic("formatter bug") }

// openDescriptors counts the descriptors of the process that point at the file. It reports false where the process has
// no /proc/self/fd (it exists on Linux only).
func openDescriptors(t *testing.T, file string) (int, bool) {
	t.Helper()

	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}

	count := 0

	for _, entry := range entries {
		target, linkErr := os.Readlink("/proc/self/fd/" + entry.Name())
		if linkErr == nil && target == file {
			count++
		}
	}

	return count, true
}

// A panic in a formatter goes on to the caller, as before, and the file is closed on the way.
func TestWriter_Write_PanicInFormatterClosesTheFile(t *testing.T) {
	t.Parallel()

	for _, format := range []string{formatJSON, formatCSV} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			file := filepath.Join(dir, "out."+format)
			writer := filebatch.Writer{OutputDir: dir, Format: format, Filename: "out.{{ .Format}}"}
			events := []exporter.ExportableEvent{panickingEvent{&exporter.FeatureEvent{
				Kind: kindFeature, ContextKind: "", UserKey: "", CreationDate: 0, Key: "", Variation: "", Value: nil,
				Default: false, Version: "", Source: "", Metadata: nil,
			}}}

			for range 100 {
				//nolint:errcheck // best-effort write in test handler or fake
				assert.PanicsWithValue(t, "formatter bug", func() { _ = writer.Write(events) })
			}

			open, counted := openDescriptors(t, file)
			if !counted {
				t.Log("no /proc/self/fd on this system: the descriptor count is not checked")

				return
			}

			assert.Zero(t, open)
		})
	}
}

func TestWriter_Write_MixedKindsUnderDefaultCSVTemplates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		csvTemplate string
		events      []exporter.ExportableEvent
		wantErr     []string
	}{
		{
			name:    "feature first",
			events:  append(featureEvents(), trackingEvents()...),
			wantErr: []string{kindFeature, kindTracking},
		},
		{
			name:    "tracking first",
			events:  append(trackingEvents(), featureEvents()...),
			wantErr: []string{kindTracking, kindFeature},
		},
		{
			name:    "usage and feature",
			events:  append(usageEvents(), featureEvents()...),
			wantErr: []string{kindUsage, kindFeature},
		},
		{
			name:        "a template of the user is applied to every kind",
			csvTemplate: "{{ .Kind}};{{ .Key}}\n",
			events:      append(trackingEvents(), featureEvents()...),
		},
		{name: "one kind", events: trackingEvents()},
		{name: "an empty batch"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			w := &filebatch.Writer{Format: formatCSV, OutputDir: dir, CsvTemplate: tt.csvTemplate}

			_, err := w.WritePath(tt.events)
			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, filebatch.ErrMixedKinds)

			for _, kind := range tt.wantErr {
				assert.Contains(t, err.Error(), kind)
			}

			entries, readErr := os.ReadDir(dir)
			require.NoError(t, readErr)
			assert.Empty(t, entries, "no ragged file is left")
		})
	}
}

func TestWriter_WriteInWith_UsesTheSettingsOfTheCall(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	w := &filebatch.Writer{Format: formatJSON}

	path, err := w.WriteInWith(dir, &filebatch.Settings{
		Format: "CSV", Filename: "out-{{ .Format}}", CsvTemplate: "{{ .Kind}};{{ .Key}}\n", Hostname: "h",
	}, trackingEvents())
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(dir, "out-csv"), path)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "tracking;random-key\n", string(got))
}

func TestWriter_Write_ParquetCodecOfTheWriter(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	w := &filebatch.Writer{Format: formatParquet, OutputDir: dir, ParquetCompressionCodec: "GZIP"}

	path, err := w.WritePath(usageEvents())
	require.NoError(t, err)

	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Positive(t, info.Size())
}

// TestWriter_Write_Modes reads back the modes of what the writer creates: the files hold user keys, so neither the
// directory nor the file is readable by others.
func TestWriter_Write_Modes(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("no POSIX file modes on this platform")
	}

	tests := []struct {
		name         string
		format       string
		wantDirMode  os.FileMode
		wantFileMode os.FileMode
	}{
		{name: "json", format: formatJSON, wantDirMode: 0o750, wantFileMode: 0o600},
		{name: "csv", format: formatCSV, wantDirMode: 0o750, wantFileMode: 0o600},
		{name: "parquet", format: formatParquet, wantDirMode: 0o750, wantFileMode: 0o600},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "nested", "out")
			writer := filebatch.Writer{Format: tt.format, OutputDir: dir, Filename: "modes.out"}

			require.NoError(t, writer.Write(featureEvents()))

			dirInfo, err := os.Stat(dir)
			require.NoError(t, err)
			assertModeWithin(t, tt.wantDirMode, dirInfo.Mode().Perm())

			fileInfo, err := os.Stat(filepath.Join(dir, "modes.out"))
			require.NoError(t, err)
			assertModeWithin(t, tt.wantFileMode, fileInfo.Mode().Perm())
		})
	}
}

// assertModeWithin checks a mode under any umask: the process umask only removes bits, so the mode has no bit beyond
// the requested one and keeps every owner bit that the requested mode has (a umask does not take these in practice).
func assertModeWithin(t *testing.T, want, got os.FileMode) {
	t.Helper()

	assert.Zero(t, got&^want, "mode %v has a bit beyond the requested %v", got, want)
	assert.Equal(t, want&0o700, got&0o700, "owner bits of %v", got)
}

// TestWriter_Write_CSVInjection writes hostile values through the default template: a line stays one line, a cell
// that a spreadsheet would run as a formula is neutralised, and a cell with a delimiter or a quote is quoted.
func TestWriter_Write_CSVInjection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		userKey   string
		want      string
		wantLines int
	}{
		{name: "plain", userKey: "abcd", want: "feature;user;abcd;1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "equals", userKey: "=1+1", want: "feature;user;'=1+1;1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "plus", userKey: "+1", want: "feature;user;'+1;1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "minus", userKey: "-1", want: "feature;user;'-1;1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "at", userKey: "@SUM(A1)", want: "feature;user;'@SUM(A1);1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "tab", userKey: "\t=1", want: "feature;user;'\t=1;1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "carriage return", userKey: "\r=1", want: "feature;user;' =1;1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "semicolon", userKey: "a;b", want: "feature;user;\"a;b\";1;k;v;YO;false;SERVER\n", wantLines: 1},
		{name: "quote", userKey: `a"b`, want: "feature;user;\"a\"\"b\";1;k;v;YO;false;SERVER\n", wantLines: 1},
		{
			name:      "newline row injection",
			userKey:   "a\nfeature;user;evil",
			want:      "feature;user;\"a feature;user;evil\";1;k;v;YO;false;SERVER\n",
			wantLines: 1,
		},
		{
			name:      "newline then equals",
			userKey:   "\n=1+1",
			want:      "feature;user;' =1+1;1;k;v;YO;false;SERVER\n",
			wantLines: 1,
		},
		{
			name:      "newline then plus",
			userKey:   "\n+cmd",
			want:      "feature;user;' +cmd;1;k;v;YO;false;SERVER\n",
			wantLines: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			writer := filebatch.Writer{Format: formatCSV, OutputDir: t.TempDir(), Filename: "inj.csv"}
			event := &exporter.FeatureEvent{
				Kind: "feature", ContextKind: "user", UserKey: tt.userKey, CreationDate: 1, Key: "k", Variation: "v",
				Value: "YO", Source: sourceServer, Default: false, Version: "", Metadata: nil,
			}

			require.NoError(t, writer.Write([]exporter.ExportableEvent{event}))

			content, err := os.ReadFile(filepath.Join(writer.OutputDir, "inj.csv"))
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(content))
			assert.Equal(t, tt.wantLines, countLines(content))
		})
	}
}

func TestWriter_Write_InvalidFilename(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		filename string
	}{
		{name: "parent traversal", filename: "../escape.json"},
		{name: "nested parent traversal", filename: "sub/../../escape.json"},
		{name: "absolute path", filename: "/etc/passwd"},
		{name: "backslash separator", filename: `a\b.json`},
		{name: "current directory", filename: "."},
		{name: "parent directory", filename: ".."},
		{name: "nul byte", filename: "bad\x00.json"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			writer := filebatch.Writer{Format: formatJSON, OutputDir: dir, Filename: tt.filename}

			err := writer.Write(featureEvents())
			require.ErrorIs(t, err, filebatch.ErrInvalidFilename)
		})
	}
}

func TestWriter_Write_RelativeSubdirectory(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		subdir   string
		filename string
		wantRel  string
	}{
		{
			name:     "writes into existing relative subdirectory",
			subdir:   "sub",
			filename: "sub/nested.json",
			wantRel:  filepath.Join("sub", "nested.json"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, tt.subdir), 0o750))

			writer := filebatch.Writer{Format: formatJSON, OutputDir: dir, Filename: tt.filename}
			require.NoError(t, writer.Write(featureEvents()))

			content, err := os.ReadFile(filepath.Join(dir, tt.wantRel))
			require.NoError(t, err)
			assert.NotEmpty(t, content)
			assert.Contains(t, string(content), "random-key")
		})
	}
}
