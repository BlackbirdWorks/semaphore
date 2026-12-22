package s3exporterv2

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

const abortMultipartTimeout = 10 * time.Second

var _ exporter.Exporter = &Exporter{}

var errNoBucket = errors.New("S3 exporter: Bucket is required")

// Exporter uploads evaluation events to Amazon S3.
type Exporter struct {
	s3Uploader              *transfermanager.Client
	AwsConfig               *aws.Config
	S3Client                *s3.Client
	Format                  string
	S3Path                  string
	Filename                string
	Hostname                string
	CsvTemplate             string
	ParquetCompressionCodec string
	Bucket                  string
	S3ClientOptions         []func(*s3.Options)
	writer                  filebatch.Writer
	initMu                  sync.Mutex
	initDone                bool
}

// Export is saving a collection of events in a file.
func (f *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	ctx = nilguard.ContextOrBackground(ctx)

	if f.Bucket == "" {
		return errNoBucket
	}

	// always through the initialiser: it takes the lock, so s3Uploader is never read while another call writes it
	initErr := f.initializeUploader(ctx)
	if initErr != nil {
		return initErr
	}

	// Create a temp directory to store the file we will produce
	outputDir, err := os.MkdirTemp("", "semaphore_s3_export")
	if err != nil {
		return fmt.Errorf("create temp dir for S3 export: %w", err)
	}
	//nolint:errcheck // best-effort temp file/directory cleanup
	defer func() { _ = os.RemoveAll(outputDir) }()

	// We call the File data exporter to get the file in the right format.
	// Files will be put in the temp directory, so we will be able to upload them to export from there.
	written, err := f.writer.WriteInWith(outputDir, &filebatch.Settings{
		Format:                  f.Format,
		Filename:                f.Filename,
		Hostname:                f.Hostname,
		CsvTemplate:             f.CsvTemplate,
		ParquetCompressionCodec: f.ParquetCompressionCodec,
	}, events)
	if err != nil {
		return fmt.Errorf("export events to temp file for S3: %w", err)
	}

	// Upload the file that was written
	return f.uploadFile(ctx, written, filepath.Base(written))
}

// IsBulk returns true: events are buffered and written to S3 in batches, one file per flush.
func (*Exporter) IsBulk() bool {
	return true
}

func newUploader(client *s3.Client) *transfermanager.Client {
	return transfermanager.New(client, func(o *transfermanager.Options) {
		if rc := client.Options().RequestChecksumCalculation; rc != aws.RequestChecksumCalculationUnset {
			o.RequestChecksumCalculation = rc
		}

		o.FailTimeout = abortMultipartTimeout
	})
}

func (f *Exporter) initializeUploader(ctx context.Context) error {
	f.initMu.Lock()
	defer f.initMu.Unlock()

	if f.initDone {
		return nil
	}

	if f.S3Client != nil {
		f.s3Uploader = newUploader(f.S3Client)
		f.initDone = true

		return nil
	}

	if f.AwsConfig == nil {
		cfg, err := loadDefaultConfig(ctx)
		if err != nil {
			return fmt.Errorf("impossible to init S3 exporter: %w", err)
		}

		f.AwsConfig = &cfg
	}

	client := s3.NewFromConfig(*f.AwsConfig, f.S3ClientOptions...)
	f.s3Uploader = newUploader(client)
	f.initDone = true

	return nil
}

// uploadFile opens a single file, uploads it to S3 and closes it before
// returning, so at most one file descriptor is open at a time, regardless of batch size.
// A file that cannot be opened fails the export, so the events are not dropped.
func (f *Exporter) uploadFile(
	ctx context.Context,
	path string,
	fileName string,
) error {
	fileHandle, err := os.Open(path) //nolint:gosec // operator-configured path
	if err != nil {
		return fmt.Errorf("open export file for S3: %w", err)
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = fileHandle.Close() }()

	_, err = f.s3Uploader.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket: aws.String(f.Bucket),
		Key:    aws.String(objectKey(f.S3Path, fileName)),
		Body:   fileHandle,
	})
	if err != nil {
		return fmt.Errorf("upload export file to S3: %w", err)
	}

	// the address of the bucket is not logged: only the name of the file, which the exporter made
	logctx.From(ctx).DebugContext(ctx, "[S3Exporter] file uploaded.", slog.String("file", fileName))

	return nil
}

// objectKey is the key of an uploaded file: the configured directory without its leading and trailing slashes, one
// slash, and the file name. No directory gives the file name alone, never a key that starts with a slash.
func objectKey(dir, fileName string) string {
	dir = strings.Trim(dir, "/")
	if dir == "" {
		return fileName
	}

	return dir + "/" + fileName
}

// defaultConfig loads the configuration of the default AWS chain; only an exporter used as a library, without an
// AwsConfig, reaches it.
func loadDefaultConfig(ctx context.Context) (aws.Config, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return aws.Config{}, fmt.Errorf("load the default AWS configuration: %w", err)
	}

	return cfg, nil
}
