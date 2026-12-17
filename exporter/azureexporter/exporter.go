package azureexporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

var (
	//nolint:staticcheck,revive // ST1005: the text is observable
	errYouShouldSpecifyAn = errors.New(
		"you should specify an AccountName.",
	)
	//nolint:staticcheck,revive // ST1005: the text is observable
	errYouShouldSpecifyA = errors.New(
		"you should specify a container.",
	)
)

var _ exporter.Exporter = &Exporter{}

// Exporter sends evaluation events to Azure Blob Storage.
type Exporter struct {
	// ClientOptions are the options of the Azure blob client (for example its HTTP transport). Nil means the defaults.
	ClientOptions *azblob.ClientOptions

	// Container is the name of your Azure Blob Storage Container similar to Buckets in S3.
	Container string

	// Storage Account Name and Key
	AccountName string
	AccountKey  string

	Format   string
	Path     string
	Filename string
	// Hostname is the name of the machine that {{ .Hostname}} stands for; empty is the name that the operating system
	// gives the machine. The relay gives the one it read once at its start.
	Hostname                string
	CsvTemplate             string
	ParquetCompressionCodec string

	// ServiceURL is the URL of the storage account e.g. https://<account>.blob.core.windows.net/
	// It can be overridden by the user to use a custom URL.
	// Default: https://<account>.blob.core.windows.net/
	ServiceURL string

	// mu guards client: it is built by the first flush that can build it and kept for the next ones.
	mu     sync.Mutex
	client *azblob.Client
	// writer is kept between flushes, so the templates are parsed once.
	writer     filebatch.Writer
	writerOnce sync.Once
}

// blobClient returns the kept client; a failed build is not kept, so the next flush tries again.
func (f *Exporter) blobClient() (*azblob.Client, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.client != nil {
		return f.client, nil
	}

	client, err := f.initializeAzureClient()
	if err != nil {
		return nil, err
	}

	f.client = client

	return client, nil
}

// Export writes the events to Azure Blob Storage.
func (f *Exporter) Export(
	ctx context.Context,
	featureEvents []exporter.ExportableEvent,
) error {
	if f.AccountName == "" {
		return fmt.Errorf("%w %v is invalid", errYouShouldSpecifyAn, f.AccountName)
	}

	if f.Container == "" {
		return fmt.Errorf("%w %v is invalid", errYouShouldSpecifyA, f.Container)
	}

	client, err := f.blobClient()
	if err != nil {
		return err
	}

	outputDir, err := os.MkdirTemp("", "semaphore_AzureBlobStorage_export")
	if err != nil {
		return fmt.Errorf("create temp dir for Azure export: %w", err)
	}
	defer func() { _ = os.RemoveAll(outputDir) }()

	f.writerOnce.Do(func() {
		f.writer = filebatch.Writer{
			Format:                  f.Format,
			Filename:                f.Filename,
			Hostname:                f.Hostname,
			CsvTemplate:             f.CsvTemplate,
			ParquetCompressionCodec: f.ParquetCompressionCodec,
		}
	})

	written, err := f.writer.WriteIn(outputDir, featureEvents)
	if err != nil {
		return fmt.Errorf("export events to temp file for Azure: %w", err)
	}

	fileHandle, err := os.Open(path.Clean(written))
	if err != nil {
		return fmt.Errorf("open the file of the Azure export: %w", err)
	}

	return f.uploadFile(ctx, client, fileHandle, filepath.Base(written))
}

// IsBulk returns true: events are buffered and written to Azure blob storage in batches, one file per flush.
func (*Exporter) IsBulk() bool {
	return true
}

func (f *Exporter) initializeAzureClient() (*azblob.Client, error) {
	url := fmt.Sprintf("https://%s.blob.core.windows.net/", f.AccountName)
	if f.ServiceURL != "" {
		url = f.ServiceURL
	}

	if f.AccountKey == "" {
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, fmt.Errorf("create default Azure credential: %w", err)
		}

		client, err := azblob.NewClient(url, cred, f.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("create Azure blob client: %w", err)
		}

		return client, nil
	}

	cred, err := azblob.NewSharedKeyCredential(f.AccountName, f.AccountKey)
	if err != nil {
		return nil, fmt.Errorf("create Azure shared key credential: %w", err)
	}

	client, err := azblob.NewClientWithSharedKeyCredential(url, cred, f.ClientOptions)
	if err != nil {
		return nil, fmt.Errorf("create Azure blob client with shared key: %w", err)
	}

	return client, nil
}

// uploadFile uploads a single file to Azure Blob Storage and closes the file
// handle before returning. Keeping the defer here (instead of in the calling
// loop) ensures at most one file descriptor is open at a time, regardless of
// batch size.
func (f *Exporter) uploadFile(
	ctx context.Context,
	client *azblob.Client,
	fileHandle *os.File,
	fileName string,
) error {
	defer func() { _ = fileHandle.Close() }()

	logger := logctx.From(ctx)

	// prepend the path
	source := fileName
	if f.Path != "" {
		source = f.Path + "/" + fileName
	}

	_, err := client.UploadFile(ctx, f.Container, source, fileHandle, nil)
	if err != nil {
		logger.ErrorContext(
			ctx,
			"[Azure Exporter] failed to upload file",
			slog.String("file", fileName),
		)

		return fmt.Errorf("upload file to Azure blob: %w", err)
	}

	logger.DebugContext(
		ctx,
		"[Azure Exporter] file uploaded.",
		slog.String("file", fileName),
	)

	return nil
}
