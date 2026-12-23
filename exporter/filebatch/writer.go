package filebatch

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"text/template"

	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/source"
	"github.com/xitongsys/parquet-go/writer"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// kindCount is the number of kinds that have their own default templates: usage records, tracking events and
	// every other event.
	kindCount    = 3
	kindOthers   = 0
	kindUsage    = 1
	kindTracking = 2
)

// dirMode and fileMode are the modes of what the writer creates: the files hold user keys, so only the owner writes
// them and the group at most reads the directory. A file or directory that exists keeps its mode.
const (
	dirMode  = 0o750
	fileMode = 0o600
)

const writeBufferSize = 32 * 1024

// ErrMixedKinds is the error of a Parquet batch, or a CSV batch with the default template, that holds events of two
// kinds: write each kind to its own exporter (or, for CSV, set csvTemplate).
var ErrMixedKinds = errors.New("a batch of this format mixes kinds of events")

// ErrInvalidFilename is returned when a computed export filename contains path separators or traversal elements
// while writing into an output directory.
var ErrInvalidFilename = errors.New("invalid export filename")

// Writer writes a batch of evaluation events to one file of a directory in the format of its fields: the part of the
// file exporter that the exporters of the object stores share (they write the batch to a temporary directory and
// upload the file). The zero value is ready to use and not safe for concurrent use.
type Writer struct {
	// kinds holds the parsed templates of each kind of event (see kindIndex), built when the kind first comes.
	kinds [kindCount]*kindTemplates
	// Format is the output format you want in your exported file.
	// Available format are JSON, CSV, and Parquet.
	// Default: JSON
	Format string
	// OutputDir is the location of the directory where to store the exported files
	// Default: the current directory
	OutputDir string
	// Filename is the name of your output file
	// You can use a templated config to define the name of your export files.
	// Available replacement are {{ .Hostname}}, {{ .Timestamp}} and {{ .Format}}.
	// {{ .Timestamp}} is the milliseconds since the epoch followed by 12 random digits. Two exports in the
	// same millisecond get the same name with a chance of about 1 in 10^12 (see exporter.ComputeFilename).
	// Default: "flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}"
	Filename string
	// Hostname is the name of the machine that {{ .Hostname}} stands for; empty is the name that the operating
	// system gives the machine. The relay gives the one it read once at its start.
	Hostname string
	// CsvTemplate is used if your output format is CSV.
	// This field will be ignored if you are using another format than CSV.
	// You can decide which fields you want in your CSV line with a go-template syntax,
	// please check exporter/feature_event.go to see what are the fields available.
	// Default:
	// {{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};
	// {{ .Default}};{{ .Source}}\n
	CsvTemplate string
	// ParquetCompressionCodec is the parquet compression codec for better space efficiency.
	// Available options https://github.com/apache/parquet-format/blob/master/Compression.md
	// Default: SNAPPY
	ParquetCompressionCodec string
	// mu serialises writes: a Writer that an exporter keeps between flushes is shared by its concurrent flushes.
	mu sync.Mutex
}

// kindTemplates are the parsed CSV and file name templates of one kind of event: a custom template is the same for
// every kind, the default of each kind is its own.
type kindTemplates struct {
	csv      *template.Template
	filename *template.Template
	// csvSource and filenameSource are the settings that the templates were parsed from: the templates are
	// valid only while the settings are the same.
	csvSource      string
	filenameSource string
}

// Settings are the fields of a Writer that an exporter hands over on every call, so a change of a setting between
// two calls is honoured as it was when every call made a new writer.
type Settings struct {
	Format                  string
	Filename                string
	Hostname                string
	CsvTemplate             string
	ParquetCompressionCodec string
}

// Write saves a collection of events in a new file: the file name comes from the filename template and the file is
// in OutputDir (the current directory when empty). The Format is set to its default and lower cased.
func (f *Writer) Write(events []exporter.ExportableEvent) error {
	_, err := f.WritePath(events)

	return err
}

// WritePath is Write that also returns the path of the file that it wrote, so a caller does not have to list the
// directory (which may hold an older file) to find it.
func (f *Writer) WritePath(events []exporter.ExportableEvent) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.writeInto(f.OutputDir, events)
}

// WriteIn is WritePath into dir instead of OutputDir, for a Writer that lives longer than one directory.
func (f *Writer) WriteIn(dir string, events []exporter.ExportableEvent) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.writeInto(dir, events)
}

// WriteInWith is WriteIn with the settings of the call: they replace the fields of the Writer first, under the lock
// of the Writer, and the parsed templates are used again only while their source strings are unchanged.
func (f *Writer) WriteInWith(dir string, settings *Settings, events []exporter.ExportableEvent) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.Format = settings.Format
	f.Filename = settings.Filename
	f.Hostname = settings.Hostname
	f.CsvTemplate = settings.CsvTemplate
	f.ParquetCompressionCodec = settings.ParquetCompressionCodec

	return f.writeInto(dir, events)
}

// templatesFor returns the templates for the kind of the first event of the batch, parsing them on the first batch of
// that kind. An empty batch gets the defaults of the evaluation events.
func (f *Writer) templatesFor(events []exporter.ExportableEvent) *kindTemplates {
	kind := kindOthers
	defaultCSV := exporter.DefaultCsvTemplate
	defaultName := exporter.DefaultFilenameTemplate

	if len(events) > 0 {
		defaultCSV = exporter.DefaultCsvTemplateFor(events[0])
		defaultName = exporter.DefaultFilenameTemplateFor(events[0])

		switch events[0].(type) {
		case *exporter.UsageEvent:
			kind = kindUsage
		case *exporter.TrackingEvent:
			kind = kindTracking
		}
	}

	cached := f.kinds[kind]
	if cached == nil || cached.csvSource != f.CsvTemplate || cached.filenameSource != f.Filename {
		f.kinds[kind] = &kindTemplates{
			csv:            exporter.ParseTemplate("csvFormat", f.CsvTemplate, defaultCSV),
			filename:       exporter.ParseTemplate("filenameFormat", f.Filename, defaultName),
			csvSource:      f.CsvTemplate,
			filenameSource: f.Filename,
		}
	}

	return f.kinds[kind]
}

func (f *Writer) writeInto(dir string, events []exporter.ExportableEvent) (string, error) {
	if strings.EqualFold(f.Format, "csv") && f.CsvTemplate == "" {
		mixErr := mixedKinds(events)
		if mixErr != nil {
			return "", mixErr
		}
	}

	templates := f.templatesFor(events)

	// Default format for the output
	if f.Format == "" {
		f.Format = "json"
	}

	f.Format = strings.ToLower(f.Format)

	// Get the filename
	filename, err := exporter.ComputeFilename(templates.filename, f.Format, f.Hostname)
	if err != nil {
		return "", fmt.Errorf("compute export filename: %w", err)
	}

	// Handle empty OutputDir and remove trailing slash
	outputDir := strings.TrimRight(dir, "/")

	var filePath string
	if outputDir == "" {
		filePath = filename
	} else {
		if !validExportFilename(filename) {
			return "", fmt.Errorf("%w: %q", ErrInvalidFilename, filename)
		}

		// Ensure OutputDir exists or create it
		mkdirAllErr := os.MkdirAll(outputDir, dirMode)
		if mkdirAllErr != nil {
			return "", fmt.Errorf("failed to create output directory: %w", mkdirAllErr)
		}

		filePath = filepath.Join(outputDir, filename)
	}

	if f.Format == "parquet" {
		return filePath, f.writeParquet(filePath, events)
	}

	return filePath, f.writeFile(filePath, templates.csv, events)
}

func validExportFilename(name string) bool {
	if name == "" || strings.ContainsAny(name, "\\\x00") {
		return false
	}

	cleaned := filepath.Clean(name)
	if cleaned == "." || cleaned == ".." {
		return false
	}

	return filepath.IsLocal(cleaned)
}

// mixedKinds is an error when the batch holds events of two kinds: their default CSV templates have other columns, so
// one file of both would have lines of different shapes. A template of the user is applied to every kind and is not
// checked.
func mixedKinds(events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		return nil
	}

	first := kindName(events[0])

	for _, event := range events[1:] {
		other := kindName(event)
		if other != first {
			return fmt.Errorf("%w: %s events and %s events", ErrMixedKinds, first, other)
		}
	}

	return nil
}

// kindName is the kind of the default templates that the event uses.
func kindName(event exporter.ExportableEvent) string {
	switch event.(type) {
	case *exporter.UsageEvent:
		return "usage"
	case *exporter.TrackingEvent:
		return "tracking"
	default:
		return "feature"
	}
}

func (f *Writer) writeFile(filePath string, csvTemplate *template.Template, events []exporter.ExportableEvent) error {
	file, err := os.OpenFile( //nolint:gosec // operator-configured path
		filePath,
		os.O_APPEND|os.O_CREATE|os.O_WRONLY,
		fileMode,
	)
	if err != nil {
		return fmt.Errorf("open export file %s: %w", filePath, err)
	}

	// A failed close means that the file on disk can be short: report it, the batch is not uploaded.
	return closeAfter(file, "export", func() error {
		out := bufio.NewWriterSize(file, writeBufferSize)

		writeErr := f.writeLines(out, csvTemplate, events)
		if writeErr != nil {
			return writeErr
		}

		return flushErr(out)
	})
}

// closeAfter runs work and then closes the file, also when work panics (the panic goes on), and joins a failed close
// to the error of work.
func closeAfter(file io.Closer, label string, work func() error) error {
	var result error

	func() {
		defer func() {
			closeFailure := file.Close()
			if closeFailure != nil {
				result = errors.Join(result, fmt.Errorf("close the %s file: %w", label, closeFailure))
			}
		}()

		result = work()
	}()

	return result
}

// writeLines writes the events, one line each, in the format of the writer.
func (f *Writer) writeLines(
	out *bufio.Writer,
	csvTemplate *template.Template,
	events []exporter.ExportableEvent,
) error {
	if f.Format != "csv" {
		err := exporter.WriteJSONLines(out, events)
		if err != nil {
			return fmt.Errorf("impossible to format the event in %s: %w", f.Format, err)
		}

		return nil
	}

	for _, event := range events {
		line, err := event.FormatInCSV(csvTemplate)
		if err != nil {
			return fmt.Errorf("impossible to format the event in %s: %w", f.Format, err)
		}

		_, err = out.Write(line)
		if err != nil {
			return fmt.Errorf("error while writing the export file: %w", err)
		}
	}

	return nil
}

// createParquetFile creates (or truncates) the parquet file with the mode of the other export files: the library
// helper creates it with the mode 0o666 less the umask, which is readable by every user.
func createParquetFile(filePath string) (*local.LocalFile, error) {
	file, err := os.OpenFile( //nolint:gosec // operator-configured path
		filePath,
		os.O_WRONLY|os.O_CREATE|os.O_TRUNC,
		fileMode,
	)
	if err != nil {
		return nil, fmt.Errorf("create parquet file %s: %w", filePath, err)
	}

	return &local.LocalFile{FilePath: filePath, File: file}, nil
}

func flushErr(out *bufio.Writer) error {
	err := out.Flush()
	if err != nil {
		return fmt.Errorf("flush the export file: %w", err)
	}

	return nil
}

func (f *Writer) writeParquet(filePath string, events []exporter.ExportableEvent) error {
	featureCount, trackingCount, usageCount := countKinds(events)

	parquetFeatureEvents := make([]exporter.FeatureEvent, 0, featureCount)
	parquetTrackingEvents := make([]exporter.TrackingEvent, 0, trackingCount)
	parquetUsageEvents := make([]exporter.UsageEvent, 0, usageCount)

	for _, event := range events {
		switch typedEvent := any(event).(type) {
		case *exporter.FeatureEvent:
			if typedEvent != nil {
				parquetFeatureEvents = append(parquetFeatureEvents, *typedEvent)
			}
		case *exporter.TrackingEvent:
			if typedEvent != nil {
				parquetTrackingEvents = append(parquetTrackingEvents, *typedEvent)
			}
		case *exporter.UsageEvent:
			if typedEvent != nil {
				parquetUsageEvents = append(parquetUsageEvents, *typedEvent)
			}
		default:
			// do nothing
		}
	}

	mixed := mixedParquetKinds(len(parquetUsageEvents), len(parquetTrackingEvents), len(parquetFeatureEvents))
	if mixed != nil {
		return mixed
	}

	if len(parquetUsageEvents) > 0 {
		return f.writeParquetUsageEvent(filePath, parquetUsageEvents)
	}

	if len(parquetTrackingEvents) > 0 {
		return f.writeParquetTrackingEvent(filePath, parquetTrackingEvents)
	}

	return f.writeParquetFeatureEvent(filePath, parquetFeatureEvents)
}

// mixedParquetKinds is an error when the events of more than one kind are to go in one Parquet file: a file has one
// schema, so a batch of two kinds would lose the events of all but one of them.
func mixedParquetKinds(usage, tracking, feature int) error {
	var kinds []string

	for kind, count := range map[string]int{"usage": usage, "tracking": tracking, "feature": feature} {
		if count > 0 {
			kinds = append(kinds, kind)
		}
	}

	if len(kinds) <= 1 {
		return nil
	}

	slices.Sort(kinds)

	return fmt.Errorf("%w: %s events and %s events", ErrMixedKinds, kinds[0], kinds[1])
}

// countKinds counts the events of each built-in type, to size the slices of the parquet rows.
func countKinds(events []exporter.ExportableEvent) (int, int, int) {
	var featureCount, trackingCount, usageCount int

	for _, event := range events {
		switch any(event).(type) {
		case *exporter.FeatureEvent:
			featureCount++
		case *exporter.TrackingEvent:
			trackingCount++
		case *exporter.UsageEvent:
			usageCount++
		default:
			// do nothing
		}
	}

	return featureCount, trackingCount, usageCount
}

// writeParquetFeatureEvent writes the feature events in a parquet file.
func (f *Writer) writeParquetFeatureEvent(filePath string, events []exporter.FeatureEvent) error {
	fileWriter, err := createParquetFile(filePath)
	if err != nil {
		return fmt.Errorf("create parquet file writer: %w", err)
	}

	return closeAfter(fileWriter, "parquet", func() error {
		return f.encodeParquetFeatureEvents(fileWriter, events)
	})
}

func (f *Writer) encodeParquetFeatureEvents(fileWriter source.ParquetFile, events []exporter.FeatureEvent) error {
	pqWriter, err := writer.NewParquetWriter(fileWriter, new(exporter.FeatureEvent), int64(runtime.NumCPU()))
	if err != nil {
		return fmt.Errorf("create parquet feature writer: %w", err)
	}

	pqWriter.CompressionType = parquet.CompressionCodec_SNAPPY

	ct, compressionCodecFromStringErr := parquet.CompressionCodecFromString(f.ParquetCompressionCodec)
	if compressionCodecFromStringErr == nil {
		pqWriter.CompressionType = ct
	}

	for i := range events {
		event := &events[i]

		eventValue, convertValueForParquetErr := event.ConvertValueForParquet()
		if convertValueForParquetErr != nil {
			return fmt.Errorf("convert event value for parquet: %w", convertValueForParquetErr)
		}

		event.Value = eventValue

		event.Metadata, convertValueForParquetErr = stringValues(event.Metadata)
		if convertValueForParquetErr != nil {
			return fmt.Errorf("convert event metadata for parquet: %w", convertValueForParquetErr)
		}

		convertValueForParquetErr = pqWriter.Write(event)
		if convertValueForParquetErr != nil {
			return fmt.Errorf("error while writing the parquet export file: %w", convertValueForParquetErr)
		}
	}

	err = pqWriter.WriteStop()
	if err != nil {
		return fmt.Errorf("stop parquet feature writer: %w", err)
	}

	return nil
}

// stringValues is a copy of the map whose values are all strings, as the parquet columns of the maps are: a string
// stays as it is, any other value (a number, a boolean, a list, nothing) is its JSON text. The map of the caller is not
// changed. Without this the parquet library writes the text of a Go reflection (such as "<bool Value>") instead.
func stringValues(values map[string]any) (map[string]any, error) {
	converted := make(map[string]any, len(values))

	for key, value := range values {
		if text, ok := value.(string); ok {
			converted[key] = text

			continue
		}

		encoded, err := json.Marshal(value, jsonkit.Wire())
		if err != nil {
			return nil, fmt.Errorf("encode the value of %q: %w", key, err)
		}

		converted[key] = string(encoded)
	}

	return converted, nil
}

// writeParquetTrackingEvent writes the tracking events in a parquet file.
func (f *Writer) writeParquetTrackingEvent(filePath string, events []exporter.TrackingEvent) error {
	for i := range events {
		var err error

		events[i].EvaluationContext, err = stringValues(events[i].EvaluationContext)
		if err != nil {
			return fmt.Errorf("convert tracking evaluation context for parquet: %w", err)
		}

		events[i].TrackingDetails, err = stringValues(events[i].TrackingDetails)
		if err != nil {
			return fmt.Errorf("convert tracking details for parquet: %w", err)
		}
	}

	return writeParquetRows(f, filePath, "tracking", events)
}

// writeParquetUsageEvent writes the usage records in a parquet file.
func (f *Writer) writeParquetUsageEvent(filePath string, events []exporter.UsageEvent) error {
	return writeParquetRows(f, filePath, "usage", events)
}

// writeParquetRows writes the rows, whose type has the parquet tags of its columns, in a parquet file.
func writeParquetRows[T any](batch *Writer, filePath, kind string, rows []T) error {
	fileWriter, err := createParquetFile(filePath)
	if err != nil {
		return fmt.Errorf("create parquet file writer: %w", err)
	}

	return closeAfter(fileWriter, "parquet", func() error {
		return encodeParquetRows(batch, fileWriter, kind, rows)
	})
}

func encodeParquetRows[T any](batch *Writer, fileWriter source.ParquetFile, kind string, rows []T) error {
	pqWriter, err := writer.NewParquetWriter(fileWriter, new(T), int64(runtime.NumCPU()))
	if err != nil {
		return fmt.Errorf("create parquet %s writer: %w", kind, err)
	}

	pqWriter.CompressionType = parquet.CompressionCodec_SNAPPY

	ct, compressionCodecFromStringErr := parquet.CompressionCodecFromString(batch.ParquetCompressionCodec)
	if compressionCodecFromStringErr == nil {
		pqWriter.CompressionType = ct
	}

	for _, row := range rows {
		err = pqWriter.Write(row)
		if err != nil {
			return fmt.Errorf("error while writing the parquet export file: %w", err)
		}
	}

	err = pqWriter.WriteStop()
	if err != nil {
		return fmt.Errorf("stop parquet %s writer: %w", kind, err)
	}

	return nil
}
