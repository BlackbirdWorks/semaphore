package fileexporter

import (
	"context"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
)

var _ exporter.Exporter = &Exporter{}

// Exporter writes evaluation events to local files.
type Exporter struct {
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
	writer                  filebatch.Writer
}

// Export is saving a collection of events in a file.
func (f *Exporter) Export(
	_ context.Context,
	events []exporter.ExportableEvent,
) error {
	// The settings go to the writer under its lock: concurrent exports share it, and the fields of the exporter are
	// only read.
	_, err := f.writer.WriteInWith(f.OutputDir, &filebatch.Settings{
		Format:                  f.Format,
		Filename:                f.Filename,
		Hostname:                f.Hostname,
		CsvTemplate:             f.CsvTemplate,
		ParquetCompressionCodec: f.ParquetCompressionCodec,
	}, events)

	if err != nil {
		// the writer names what failed: the text of the error stays the one of the exporter before the split
		return err
	}

	return nil
}

// IsBulk return false if we should directly send the data as soon as it is produce
// and true if we collect the data to send them in bulk.
func (*Exporter) IsBulk() bool {
	return true
}
