package gcstorageexporter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sync"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
)

var (
	//nolint:staticcheck,revive // ST1005: the text is observable
	errYouShouldSpecifyA = errors.New(
		"you should specify a bucket.",
	)
)

var _ exporter.Exporter = &Exporter{}

// Exporter writes evaluation events to Google Cloud Storage.
type Exporter struct {
	// Bucket is the name of your S3 Bucket.
	Bucket string
	// Format is the output format you want in your exported file.
	// Available format are JSON, CSV, and Parquet.
	// Default: JSON
	Format string
	// Path allows you to specify in which directory you want to export your data.
	Path string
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
	// {{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};{{ .Default}}\n
	CsvTemplate string
	// ParquetCompressionCodec is the parquet compression codec for better space efficiency.
	// Available options https://github.com/apache/parquet-format/blob/master/Compression.md
	// Default: SNAPPY
	ParquetCompressionCodec string
	// Options are Google Cloud Api options to connect to Google Storage SDK
	Options []option.ClientOption

	// mu guards client: it is built by the first flush that can build it and kept for the next ones.
	mu     sync.Mutex
	client *storage.Client
	// writer is kept between flushes, so the templates are parsed once.
	writer     filebatch.Writer
	writerOnce sync.Once
}

// Close closes the Google Cloud Storage client that the flushes kept. A flush after Close builds a new one.
func (f *Exporter) Close() error {
	f.mu.Lock()
	client := f.client
	f.client = nil
	f.mu.Unlock()

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("close GCS client: %w", err)
	}

	return nil
}

// storageClient returns the kept client; a failed build is not kept, so the next flush tries again.
func (f *Exporter) storageClient(ctx context.Context) (*storage.Client, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.client != nil {
		return f.client, nil
	}

	// The client lives as long as the exporter, not as long as the flush that built it.
	client, err := storage.NewClient(context.WithoutCancel(ctx), f.Options...)
	if err != nil {
		return nil, fmt.Errorf("create GCS client: %w", err)
	}

	f.client = client

	return client, nil
}

// IsBulk returns true: events are buffered and written to Google Cloud Storage in batches, one file per flush.
func (*Exporter) IsBulk() bool {
	return true
}

// Export is saving a collection of events in a file.
func (f *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	if f.Bucket == "" {
		return fmt.Errorf("%w %v is invalid", errYouShouldSpecifyA, f.Bucket)
	}

	client, err := f.storageClient(ctx)
	if err != nil {
		return err
	}

	// Create a temp directory to store the file we will produce
	outputDir, err := os.MkdirTemp("", "semaphore_GoogleCloudStorage_export")
	if err != nil {
		return fmt.Errorf("create temp dir for GCS export: %w", err)
	}
	defer func() { _ = os.RemoveAll(outputDir) }()

	// We call the file batch writer to get the file in the right format.
	// The file is put in the temp directory, so we can upload it from there.
	f.writerOnce.Do(func() {
		f.writer = filebatch.Writer{
			Format:                  f.Format,
			Filename:                f.Filename,
			Hostname:                f.Hostname,
			CsvTemplate:             f.CsvTemplate,
			ParquetCompressionCodec: f.ParquetCompressionCodec,
		}
	})

	written, err := f.writer.WriteIn(outputDir, events)
	if err != nil {
		return fmt.Errorf("export events to temp file for GCS: %w", err)
	}

	fileHandle, err := os.Open(path.Clean(written))
	if err != nil {
		return fmt.Errorf("open the file of the GCS export: %w", err)
	}

	return f.uploadFile(ctx, client, fileHandle, filepath.Base(written))
}

// uploadFile uploads a single file to Google Cloud Storage and closes the file
// handle before returning. Keeping the defer here (instead of in the calling loop)
// ensures at most one file descriptor is open at a time, regardless of batch size.
func (f *Exporter) uploadFile(
	ctx context.Context,
	client *storage.Client,
	fileHandle *os.File,
	fileName string,
) error {
	defer func() { _ = fileHandle.Close() }()

	// prepend the path
	source := fileName
	if f.Path != "" {
		source = path.Clean(f.Path + "/" + fileName)
	}

	wc := client.Bucket(f.Bucket).Object(source).NewWriter(ctx)
	_, err := io.Copy(wc, fileHandle)
	// The GCS writer buffers the payload and flushes it on Close, so upload
	// failures surface from Close rather than from io.Copy. Capture both so a
	// failed upload is reported instead of silently swallowed.
	closeErr := wc.Close()
	if closeErr != nil && err == nil {
		err = closeErr
	}

	if err != nil {
		return fmt.Errorf(
			"error: [GCP Exporter] impossible to copy the file from %s to bucket %s: %w",
			source,
			f.Bucket,
			err,
		)
	}

	return nil
}
