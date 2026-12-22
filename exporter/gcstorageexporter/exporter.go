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

// ErrClosed is returned by a flush that comes after Close: the exporter builds no client again.
var ErrClosed = errors.New("the GCS exporter is closed")

var (
	//nolint:staticcheck,revive // ST1005: the text is observable
	errYouShouldSpecifyA = errors.New(
		"you should specify a bucket.",
	)
)

var _ exporter.Exporter = &Exporter{}

// Exporter writes evaluation events to Google Cloud Storage.
type Exporter struct {
	client                  *storage.Client
	clientCancel            context.CancelFunc
	Bucket                  string
	Format                  string
	Path                    string
	Filename                string
	Hostname                string
	CsvTemplate             string
	ParquetCompressionCodec string
	Options                 []option.ClientOption
	writer                  filebatch.Writer
	mu                      sync.Mutex
	closed                  bool
}

// Close closes the Google Cloud Storage client that the flushes kept. A flush after Close returns [ErrClosed] and
// builds no client; Close can be called more than once.
func (f *Exporter) Close() error {
	f.mu.Lock()
	client, clientCancel := f.client, f.clientCancel
	f.client, f.clientCancel = nil, nil
	f.closed = true
	f.mu.Unlock()

	if clientCancel != nil {
		clientCancel()
	}

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("close GCS client: %w", err)
	}

	return nil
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
	if f.isClosed() {
		return ErrClosed
	}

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
	//nolint:errcheck // best-effort temp file/directory cleanup
	defer func() { _ = os.RemoveAll(outputDir) }()

	// We call the file batch writer to get the file in the right format.
	// The file is put in the temp directory, so we can upload it from there.
	written, err := f.writer.WriteInWith(outputDir, &filebatch.Settings{
		Format:                  f.Format,
		Filename:                f.Filename,
		Hostname:                f.Hostname,
		CsvTemplate:             f.CsvTemplate,
		ParquetCompressionCodec: f.ParquetCompressionCodec,
	}, events)
	if err != nil {
		return fmt.Errorf("export events to temp file for GCS: %w", err)
	}

	fileHandle, err := os.Open(path.Clean(written))
	if err != nil {
		return fmt.Errorf("open the file of the GCS export: %w", err)
	}

	return f.uploadFile(ctx, client, fileHandle, filepath.Base(written))
}

// isClosed reports whether Close was called.
func (f *Exporter) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.closed
}

// storageClient returns the kept client; a failed build is not kept, so the next flush tries again.
func (f *Exporter) storageClient(ctx context.Context) (*storage.Client, error) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()

		return nil, ErrClosed
	}

	if f.client != nil {
		client := f.client
		f.mu.Unlock()

		return client, nil
	}

	opts := f.Options
	f.mu.Unlock()

	// The client and its credentials live as long as the exporter, not as long as the flush that built it.
	clientCtx, clientCancel := context.WithCancel(context.WithoutCancel(ctx))

	client, err := storage.NewClient(clientCtx, opts...)
	if err != nil {
		clientCancel()

		return nil, fmt.Errorf("create GCS client: %w", err)
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()

		clientCancel()

		//nolint:errcheck // best-effort close after concurrent shutdown
		_ = client.Close()

		return nil, ErrClosed
	}

	if f.client != nil {
		existing := f.client
		f.mu.Unlock()

		clientCancel()

		//nolint:errcheck // best-effort close of superseded client
		_ = client.Close()

		return existing, nil
	}

	f.client = client
	f.clientCancel = clientCancel
	f.mu.Unlock()

	return client, nil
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
	//nolint:errcheck // best-effort close during teardown or error rollback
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
