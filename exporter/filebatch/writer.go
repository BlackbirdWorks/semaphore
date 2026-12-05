package filebatch

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"text/template"

	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/writer"

	"github.com/blackbirdworks/semaphore/exporter"
)

// Writer writes a batch of evaluation events to one file of a directory in the format of its fields: the part of the
// file exporter that the exporters of the object stores share (they write the batch to a temporary directory and
// upload the file). The zero value is ready to use and not safe for concurrent use.
type Writer struct {
	parsedCSVTemplate *template.Template
	filenameTemplate  *template.Template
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
	initTemplates           sync.Once
}

// Write saves a collection of events in a new file: the file name comes from the filename template and the file is
// in OutputDir (the current directory when empty). The Format is set to its default and lower cased.
func (f *Writer) Write(events []exporter.ExportableEvent) error {
	// Parse the template only once
	f.initTemplates.Do(func() {
		f.parsedCSVTemplate = exporter.ParseTemplate(
			"csvFormat",
			f.CsvTemplate,
			exporter.DefaultCsvTemplate,
		)
		f.filenameTemplate = exporter.ParseTemplate(
			"filenameFormat",
			f.Filename,
			exporter.DefaultFilenameTemplate,
		)
	})

	// Default format for the output
	if f.Format == "" {
		f.Format = "json"
	}

	f.Format = strings.ToLower(f.Format)

	// Get the filename
	filename, err := exporter.ComputeFilename(f.filenameTemplate, f.Format)
	if err != nil {
		return fmt.Errorf("compute export filename: %w", err)
	}

	// Handle empty OutputDir and remove trailing slash
	outputDir := strings.TrimRight(f.OutputDir, "/")

	var filePath string
	if outputDir == "" {
		filePath = filename
	} else {
		// Ensure OutputDir exists or create it
		//nolint:gosec // G302/G304: the path is chosen by the operator
		mkdirAllErr := os.MkdirAll(outputDir, 0o755)
		if mkdirAllErr != nil {
			return fmt.Errorf("failed to create output directory: %w", mkdirAllErr)
		}

		filePath = filepath.Join(outputDir, filename)
	}

	if f.Format == "parquet" {
		return f.writeParquet(filePath, events)
	}

	return f.writeFile(filePath, events)
}

func (f *Writer) writeFile(filePath string, events []exporter.ExportableEvent) error {
	//nolint:gosec // G302/G304: the path is chosen by the operator
	file, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open export file %s: %w", filePath, err)
	}
	defer func() { _ = file.Close() }()

	for _, event := range events {
		var (
			line     []byte
			innerErr error
		)

		// Convert the line in the right format
		switch f.Format {
		case "csv":
			line, innerErr = event.FormatInCSV(f.parsedCSVTemplate)
		default:
			line, innerErr = event.FormatInJSON()
		}

		// Handle error and write line into the file
		if innerErr != nil {
			return fmt.Errorf("impossible to format the event in %s: %w", f.Format, innerErr)
		}

		_, errWrite := file.Write(line)
		if errWrite != nil {
			return fmt.Errorf("error while writing the export file: %w", errWrite)
		}
	}

	return nil
}

func (f *Writer) writeParquet(filePath string, events []exporter.ExportableEvent) error {
	parquetFeatureEvents := make([]exporter.FeatureEvent, 0)
	parquetTrackingEvents := make([]exporter.TrackingEvent, 0)
	parquetUsageEvents := make([]exporter.UsageEvent, 0)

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

	if len(parquetUsageEvents) > 0 {
		return f.writeParquetUsageEvent(filePath, parquetUsageEvents)
	}

	if len(parquetTrackingEvents) > 0 {
		return f.writeParquetTrackingEvent(filePath, parquetTrackingEvents)
	}

	return f.writeParquetFeatureEvent(filePath, parquetFeatureEvents)
}

// writeParquetFeatureEvent writes the feature events in a parquet file.
func (f *Writer) writeParquetFeatureEvent(filePath string, events []exporter.FeatureEvent) error {
	fileWriter, err := local.NewLocalFileWriter(filePath)
	if err != nil {
		return fmt.Errorf("create parquet file writer: %w", err)
	}
	defer func() { _ = fileWriter.Close() }()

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

// writeParquetTrackingEvent writes the tracking events in a parquet file.
func (f *Writer) writeParquetTrackingEvent(
	filePath string,
	events []exporter.TrackingEvent,
) error {
	fileWriter, err := local.NewLocalFileWriter(filePath)
	if err != nil {
		return fmt.Errorf("create parquet file writer: %w", err)
	}
	defer func() { _ = fileWriter.Close() }()

	pqWriter, err := writer.NewParquetWriter(fileWriter, new(exporter.TrackingEvent), int64(runtime.NumCPU()))
	if err != nil {
		return fmt.Errorf("create parquet tracking writer: %w", err)
	}

	pqWriter.CompressionType = parquet.CompressionCodec_SNAPPY

	ct, compressionCodecFromStringErr := parquet.CompressionCodecFromString(f.ParquetCompressionCodec)
	if compressionCodecFromStringErr == nil {
		pqWriter.CompressionType = ct
	}

	for _, event := range events {
		err = pqWriter.Write(event)
		if err != nil {
			return fmt.Errorf("error while writing the parquet export file: %w", err)
		}
	}

	err = pqWriter.WriteStop()
	if err != nil {
		return fmt.Errorf("stop parquet tracking writer: %w", err)
	}

	return nil
}

// writeParquetUsageEvent writes the usage records in a parquet file.
func (f *Writer) writeParquetUsageEvent(filePath string, events []exporter.UsageEvent) error {
	fileWriter, err := local.NewLocalFileWriter(filePath)
	if err != nil {
		return fmt.Errorf("create parquet file writer: %w", err)
	}
	defer func() { _ = fileWriter.Close() }()

	pqWriter, err := writer.NewParquetWriter(fileWriter, new(exporter.UsageEvent), int64(runtime.NumCPU()))
	if err != nil {
		return fmt.Errorf("create parquet usage writer: %w", err)
	}

	pqWriter.CompressionType = parquet.CompressionCodec_SNAPPY

	ct, compressionCodecFromStringErr := parquet.CompressionCodecFromString(f.ParquetCompressionCodec)
	if compressionCodecFromStringErr == nil {
		pqWriter.CompressionType = ct
	}

	for _, event := range events {
		err = pqWriter.Write(event)
		if err != nil {
			return fmt.Errorf("error while writing the parquet export file: %w", err)
		}
	}

	err = pqWriter.WriteStop()
	if err != nil {
		return fmt.Errorf("stop parquet usage writer: %w", err)
	}

	return nil
}
