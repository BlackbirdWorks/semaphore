package s3retrieverv2

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/internal/folderloader"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var (
	errDownloaderIsNotInitialized = errors.New("downloader is not initialized")
	errListerIsNotInitialized     = errors.New("lister is not initialized")
	errS3RetrieverNotInitialized  = errors.New(
		"S3 retriever not initialized: call Init (Item is empty means folder mode)",
	)
)

// retrieverMode is how the retriever reads the bucket, it is derived from the configuration by Init.
type retrieverMode string

const (
	// singleFileMode downloads the file set in Item. It is the zero value so a Retriever
	// used without calling Init keeps its original behavior.
	singleFileMode retrieverMode = ""
	// folderMode merges the files selected by Prefix, Pattern and Recursive (Item is not set).
	folderMode retrieverMode = "folder"
)

// Retriever is a configuration struct for a S3 retriever.
type Retriever struct {
	lister ListerAPI
	// downloader is an internal field, it is the downloader use by the AWS-SDK
	downloader DownloaderAPI
	// AwsConfig is the AWS SDK configuration object we will use to
	// download your feature flag configuration file.
	AwsConfig *aws.Config
	// loader is the folder mode engine, set by Init (nil in single file mode). It is atomic so
	// that OutputFormat can read it without waiting for a Retrieve holding mu.
	loader atomic.Pointer[folderloader.Loader]
	// status is read by Status without the mutex: a Retrieve holds it for the whole download.
	status atomic.Pointer[statusValue]
	// Pattern is an optional glob (see path.Match) matched against the file name only (the last
	// element of the key, not the whole path) of each object found in folder mode (ex: "*.yaml").
	// It can't contain a "/". If empty, all the objects are used. Can't be used with Item.
	Pattern string
	// Bucket is the name of your S3 Bucket.
	Bucket string
	// Prefix is a key prefix (ex: "flags/") restricting the files loaded in folder mode.
	// Empty (or "/") is the root of the bucket. Leading "/" are trimmed and a trailing "/" is added
	// if missing. Can't be used with Item.
	Prefix string
	// mode is set by Init, from Item, and only read under mu.
	mode retrieverMode
	// Item is the path to your flag file in your bucket.
	// If it is not set, the retriever is in folder mode: all the files selected by Prefix, Pattern
	// and Recursive are merged into a single flag set.
	Item string
	// S3ClientOptions is a list of functional options to configure the S3 client.
	// Provide additional functional options to further configure the behavior of the client,
	// such as changing the client's endpoint or adding custom middleware behavior.
	// For more information about the options, please check:
	// https://pkg.go.dev/github.com/aws/aws-sdk-go-v2/service/s3#Options
	S3ClientOptions []func(*s3.Options)
	// mu protects downloader, lister and loader, and serializes Retrieve calls.
	mu sync.Mutex
	// Recursive makes the folder mode also look into the "sub folders" of Prefix.
	// If false only the direct children of Prefix are used. Can't be used with Item.
	Recursive bool
}

// Init is initializing the retriever to start fetching the flags configuration.
// Calling it again keeps the cache of the folder mode only if the folder settings (Bucket, Prefix,
// Pattern, Recursive) are unchanged, otherwise it starts clean.
// The S3 clients are only built once: AwsConfig and S3ClientOptions changed after a first Init
// are ignored until Shutdown.
func (s *Retriever) Init(ctx context.Context, _ *string) error {
	ctx = nilguard.ContextOrBackground(ctx)

	s.status.Store(&statusValue{retriever.RetrieverNotReady})

	err := folderloader.Validate("item", s.Item, s.Prefix, s.Pattern, s.Recursive)
	if err != nil {
		s.status.Store(&statusValue{retriever.RetrieverError})

		return fmt.Errorf("impossible to init S3 retriever v2: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.mode = singleFileMode
	if s.Item == "" {
		s.mode = folderMode
		s.initLoader()
	} else {
		s.loader.Store(nil)
	}
	// Single file mode only needs a downloader, folder mode needs a lister too.
	err = s.initClients(ctx, s.mode == folderMode)
	if err != nil {
		s.status.Store(&statusValue{retriever.RetrieverError})

		return fmt.Errorf("impossible to init S3 retriever v2: %w", err)
	}

	s.status.Store(&statusValue{retriever.RetrieverReady})

	return nil
}

// Shutdown gracefully shutdown the provider and set the status as not ready.
func (s *Retriever) Shutdown(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.status.Store(&statusValue{retriever.RetrieverNotReady})
	s.downloader = nil

	s.lister = nil
	if l := s.loader.Load(); l != nil {
		l.Reset()
	}

	return nil
}

// Status is the function returning the internal state of the retriever.
func (s *Retriever) Status() retriever.Status {
	return s.loadStatus()
}

// Retrieve is the function in charge of fetching the flag configuration.
func (s *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	ctx = nilguard.ContextOrBackground(ctx)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.downloader == nil {
		s.status.Store(&statusValue{retriever.RetrieverError})

		return nil, errDownloaderIsNotInitialized
	}

	if s.mode == folderMode {
		if s.lister == nil {
			s.status.Store(&statusValue{retriever.RetrieverError})

			return nil, errListerIsNotInitialized
		}

		res, err := s.loader.Load().Load(ctx)
		if err != nil {
			return res, fmt.Errorf("loading the S3 folder: %w", err)
		}

		return res, nil
	}

	if s.Item == "" {
		return nil, errS3RetrieverNotInitialized
	}

	content, _, err := s.downloadWithETag(ctx, s.Item)
	if err != nil {
		return nil, fmt.Errorf("unable to download item from S3 %q, %w", s.Item, err)
	}

	return content, nil
}

// downloadObject fetches the content of a single object, with the ETag of the downloaded version.
func downloadObject(ctx context.Context, d DownloaderAPI, bucket, key string) ([]byte, string, error) {
	writerAt := &limitedBuffer{buf: types.NewWriteAtBuffer([]byte{}), limit: shared.MaxBodyBytes}

	out, err := d.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(key),
		WriterAt: writerAt,
	})
	if err != nil {
		return nil, "", fmt.Errorf("S3 downloader: %w", err)
	}

	return writerAt.buf.Bytes(), aws.ToString(out.ETag), nil
}

// limitedBuffer is the buffer that the downloader writes the object into, which refuses a byte at or past limit: an
// object longer than limit is a [boundedio.LimitError], the error that the other retrievers give for a long body.
type limitedBuffer struct {
	buf   *types.WriteAtBuffer
	limit int64
}

// WriteAt writes p at off, unless the write ends past the limit.
func (b *limitedBuffer) WriteAt(p []byte, off int64) (int, error) {
	if off >= 0 && off > b.limit-int64(len(p)) {
		return 0, &boundedio.LimitError{Limit: b.limit}
	}

	n, err := b.buf.WriteAt(p, off)
	if err != nil {
		return n, fmt.Errorf("write the downloaded object: %w", err)
	}

	return n, nil
}

// OutputFormat declares the format of the bytes returned by Retrieve.
// In single file mode it is the format of the file, unknown here, so we return an empty string to
// let the global file format apply.
// In folder mode the merged flag set is encoded in the format of the files found by the last
// Retrieve ("json" for an empty flag set). Before the first Retrieve it is guessed from Pattern.
func (s *Retriever) OutputFormat() string {
	if l := s.loader.Load(); l != nil {
		return l.OutputFormat()
	}

	return ""
}

// SetDownloader sets the downloader used to fetch objects from S3.
func (s *Retriever) SetDownloader(downloader DownloaderAPI) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.downloader = downloader
}

// SetLister overrides the component used to list the objects of the bucket (folder mode).
func (s *Retriever) SetLister(lister ListerAPI) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lister = lister
}

// initLoader creates the folder loader, or keeps the current one if the settings did not change.
// The caller must hold s.mu.
func (s *Retriever) initLoader() {
	s.loader.Store(folderloader.Reuse(s.loader.Load(), &s3Store{r: s}, &folderloader.Options{
		Prefix: s.Prefix, Pattern: s.Pattern, Recursive: s.Recursive,
		Location: s.Bucket, LocationKey: "bucket", Provider: "S3",
	}))
}

// initClients builds the S3 clients that were not provided (see SetDownloader and SetLister).
// The caller must hold s.mu.
func (s *Retriever) initClients(ctx context.Context, needLister bool) error {
	if s.downloader != nil && (!needLister || s.lister != nil) {
		return nil
	}

	if s.AwsConfig == nil {
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return fmt.Errorf("load AWS default config for S3 retriever: %w", err)
		}

		s.AwsConfig = &cfg
	}

	client := s3.NewFromConfig(*s.AwsConfig, s.S3ClientOptions...)
	if s.downloader == nil {
		s.downloader = transfermanager.New(client)
	}

	if needLister && s.lister == nil {
		s.lister = client
	}

	return nil
}

// downloadWithETag fetches the content of a single object, with the ETag of the downloaded version.
func (s *Retriever) downloadWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return downloadObject(ctx, s.downloader, s.Bucket, key)
}

var _ retriever.InitializableRetriever = (*Retriever)(nil)

// statusValue boxes a status so that it can be stored atomically.
type statusValue struct{ value retriever.Status }

// loadStatus is the status, not ready before the first Init.
func (s *Retriever) loadStatus() retriever.Status {
	boxed := s.status.Load()
	if boxed == nil || boxed.value == "" {
		return retriever.RetrieverNotReady
	}

	return boxed.value
}
