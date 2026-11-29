package manifestreader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

// GCSStoreConfig is the setting of a [GCSStore].
type GCSStoreConfig struct {
	// Bucket is the bucket of the objects.
	Bucket string
	// Prefix is put before every key, with a slash between: a key of the manifest is read at <prefix>/<key>. Empty
	// means none.
	Prefix string
	// Endpoint overrides the JSON API address, for an emulator or a private endpoint (https://host/storage/v1/). With
	// no CredentialsJSON the requests carry no credentials at all.
	Endpoint string
	// CredentialsJSON is the key file of a service account. Empty means the ambient credentials of the environment
	// (application default credentials) when there is no Endpoint, and none with one.
	CredentialsJSON Secret
	// RequestTimeout bounds one Get from the request to the last byte of the body. Zero means
	// [DefaultCloudRequestTimeout].
	RequestTimeout time.Duration
}

// GCSStore is an [ObjectStore] on a Google Cloud Storage bucket. The ETag is the generation of the object, and a
// conditional read is an ifGenerationNotMatch precondition: an unchanged object costs one request with no body. A
// version is a generation too. It issues the media download of the object and nothing else: no listing and no
// metadata request.
//
// The client is built with the retries of the library turned off: the reader owns the retries and their budget, so a
// throttled request is not repeated inside the call. An object stored with Content-Encoding gzip is served
// decompressed by the service and fails the checksum of the manifest: objects of the control plane are stored plain.
type GCSStore struct {
	client  *storage.Client
	bucket  *storage.BucketHandle
	prefix  string
	name    string
	timeout time.Duration
}

var _ ObjectStore = (*GCSStore)(nil)

// NewGCSStore checks the setting and returns the store. ctx is used for the lookup of ambient credentials only; it
// does not bound the life of the store.
func NewGCSStore(ctx context.Context, cfg *GCSStoreConfig) (*GCSStore, error) {
	err := checkCloudSetting(cfg.Bucket, cfg.Prefix, cfg.Endpoint, cfg.RequestTimeout)
	if err != nil {
		return nil, err
	}

	opts := []option.ClientOption{storage.WithJSONReads()}

	switch {
	case cfg.CredentialsJSON.IsSet():
		opts = append(opts, option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(cfg.CredentialsJSON.Reveal())))
	case cfg.Endpoint != "":
		opts = append(opts, option.WithoutAuthentication())
	}

	if cfg.Endpoint != "" {
		opts = append(opts, option.WithEndpoint(cfg.Endpoint))
	}

	client, err := storage.NewClient(context.WithoutCancel(ctx), opts...)
	if err != nil {
		// the cause is dropped: it may quote the key file
		return nil, fmt.Errorf("%w: the Google Cloud Storage client cannot be built", ErrInvalidConfig)
	}

	client.SetRetry(storage.WithPolicy(storage.RetryNever))

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = DefaultCloudRequestTimeout
	}

	return &GCSStore{
		client: client, bucket: client.Bucket(cfg.Bucket), prefix: cfg.Prefix, name: cfg.Bucket, timeout: timeout,
	}, nil
}

// Format implements [fmt.Formatter]: every verb prints the bucket and nothing of the setting.
func (s *GCSStore) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte("GCSStore{" + s.name + "}")) }

// Close releases the client. A Get after it fails.
func (s *GCSStore) Close() error {
	err := s.client.Close()
	if err != nil {
		return fmt.Errorf("close the Google Cloud Storage client: %w", err)
	}

	return nil
}

// Get implements [ObjectStore]. See [GCSStore] for the rules.
func (s *GCSStore) Get(ctx context.Context, req GetRequest) (Object, error) {
	if !ValidCloudKey(req.Key) {
		return Object{}, &FetchError{Err: ErrCloudKeyRefused, Reason: ReasonDenied}
	}

	handle, held, err := s.handle(req)
	if err != nil {
		return Object{}, err
	}

	conditional := held > 0

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	reader, err := handle.NewReader(ctx)
	if err != nil {
		return Object{}, classifyGCS(ctx, err, conditional)
	}

	defer func() { _ = reader.Close() }()

	gen := reader.Attrs.Generation

	switch {
	case gen <= 0:
		return Object{}, &FetchError{Err: ErrCloudNoValidator, Reason: ReasonError, Retryable: true}
	case conditional && gen == held:
		// a server that ignores the precondition: the body is not read
		return Object{}, ErrNotModified
	}

	var length *int64
	if size := reader.Attrs.Size; size >= 0 {
		length = &size
	}

	body, err := readBody(reader, length, max(req.Limit, 0))
	if err != nil {
		if ctx.Err() != nil {
			return Object{}, endedFailure(ctx)
		}

		return Object{}, err
	}

	return Object{Bytes: body, ETag: strconv.FormatInt(gen, 10)}, nil
}

// handle is the object of the request at the version it names, with the precondition of its ETag. held is the
// generation the ETag holds, or zero when the request is no conditional one: an ETag that is not a generation
// (another store wrote it) makes no condition, and the read is a full one.
func (s *GCSStore) handle(req GetRequest) (*storage.ObjectHandle, int64, error) {
	handle := s.bucket.Object(cloudName(s.prefix, req.Key))

	if req.VersionID != "" {
		gen, err := strconv.ParseInt(req.VersionID, 10, 64)
		if err != nil || gen <= 0 {
			return nil, 0, ErrNotFound // no generation has this form
		}

		handle = handle.Generation(gen)
	}

	held, err := strconv.ParseInt(req.ETag, 10, 64)
	if err == nil && held > 0 {
		return handle.If(storage.Conditions{GenerationNotMatch: held}), held, nil
	}

	return handle, 0, nil
}

// bucketMissing is the start of the message of the 404 for a bucket that does not exist; the one for an object
// starts with "No such object".
const bucketMissing = "the specified bucket does not exist"

// missingBucket reports the 404 for a bucket. The library keeps the raw JSON document of a failed download in Body and
// fills Message for the other calls only, so both are read.
func missingBucket(apiErr *googleapi.Error) bool {
	message := apiErr.Message

	var doc struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}

	if json.Unmarshal([]byte(apiErr.Body), &doc) == nil && doc.Error.Message != "" {
		message = doc.Error.Message
	}

	return strings.HasPrefix(strings.ToLower(message), bucketMissing)
}

// classifyGCS maps the error of a read to the results of [ObjectStore].
func classifyGCS(ctx context.Context, err error, conditional bool) error {
	if ctx.Err() != nil {
		return endedFailure(ctx)
	}

	apiErr, isAPI := errors.AsType[*googleapi.Error](err)
	if !isAPI {
		return transportFailure(err)
	}

	if apiErr.Code == http.StatusNotModified {
		if conditional {
			return ErrNotModified
		}

		return &FetchError{Err: cloudStatus(apiErr.Code), Reason: ReasonError}
	}

	if apiErr.Code == http.StatusNotFound && missingBucket(apiErr) {
		return &FetchError{Err: ErrCloudNoContainer, Reason: ReasonDenied}
	}

	wait := retryAfter(apiErr.Header.Get("Retry-After"), MaxCloudRetryAfter)

	return statusResult(apiErr.Code, wait, false)
}
