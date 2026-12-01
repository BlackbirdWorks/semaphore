package manifestreader

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/internal/bodyread"
)

// S3Provider gives the S3 client of a named connection. [connection.Factory] implements it. The store asks
// on every call, so a client the factory replaced after a reload is picked up and there is never a second
// client for the connection.
type S3Provider interface {
	S3(ctx context.Context, name string) (*s3.Client, error)
}

// S3Store is an [ObjectStore] on the S3 client of a connection. It issues GetObject for reads, ListObjectsV2 for
// listings and HeadObject for the description of one key.
type S3Store struct {
	NoLifecycle

	provider   S3Provider
	connection string
	bucket     string
}

// NewS3Store returns the store of bucket on the connection named connectionName. Keys are absolute bucket keys,
// as the publisher writes them (a key prefix is applied by the publisher only): the store fetches exactly the key
// it is given and never adds a prefix.
func NewS3Store(provider S3Provider, connectionName, bucket string) *S3Store {
	return &S3Store{provider: provider, connection: connectionName, bucket: bucket}
}

var _ ObjectStore = (*S3Store)(nil)

// Get implements [ObjectStore] with GetObject, IfNoneMatch and VersionId. The body is read into one buffer
// sized from the Content-Length (or from the limit when the answer has none), never beyond the limit.
func (s *S3Store) Get(ctx context.Context, req GetRequest) (Object, error) {
	client, err := s.provider.S3(ctx, s.connection)
	if err != nil {
		// the connection is unknown or not S3: a configuration problem, not a transient one
		return Object{}, &FetchError{Err: err, Reason: ReasonDenied, Retryable: false}
	}

	input := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(req.Key)}
	if req.ETag != "" {
		input.IfNoneMatch = aws.String(req.ETag)
	}

	if req.VersionID != "" {
		input.VersionId = aws.String(req.VersionID)
	}

	limit := max(req.Limit, 0) // a negative limit is a zero one: see GetRequest.Limit

	out, err := client.GetObject(ctx, input)
	if err != nil {
		return Object{}, classifyS3(err, req.VersionID != "")
	}

	defer func() { _ = out.Body.Close() }()

	buf, err := readBody(out.Body, out.ContentLength, limit)
	if err != nil {
		return Object{}, err
	}

	return Object{Bytes: buf, ETag: aws.ToString(out.ETag), Modified: aws.ToTime(out.LastModified)}, nil
}

// readBody reads the body within limit (see [bodyread.Read]). A transfer error, and a body that ends before its
// Content-Length, are retryable.
func readBody(body io.Reader, contentLength *int64, limit int64) ([]byte, error) {
	data, err := bodyread.Read(body, contentLength, limit)

	switch {
	case err == nil:
		return data, nil
	case errors.Is(err, bodyread.ErrTooLarge):
		return nil, ErrTooLarge
	default:
		return nil, &FetchError{Err: err, Reason: ReasonError, Retryable: true}
	}
}

// classifyS3 maps an SDK error to the results of [ObjectStore]. The 304 comes first: the SDK reports it as an
// error and it is not one.
func classifyS3(err error, withVersion bool) error {
	if connection.IsNotModified(err) {
		return ErrNotModified
	}

	status := 0
	if respErr, found := errors.AsType[*awshttp.ResponseError](err); found {
		status = respErr.HTTPStatusCode()
	}

	// a missing bucket is a 404 too, but it is the configuration that is wrong, not the object that is missing
	apiErr, isAPI := errors.AsType[smithy.APIError](err)
	if isAPI && apiErr.ErrorCode() == "NoSuchBucket" {
		return &FetchError{Err: err, Reason: ReasonDenied, Retryable: false}
	}

	if isNotFound(err, status, withVersion) {
		return ErrNotFound
	}

	switch {
	case status == http.StatusTooManyRequests, status >= http.StatusInternalServerError:
		return &FetchError{
			Err: err, Reason: ReasonError, Retryable: true,
			Throttled: status == http.StatusTooManyRequests || isAPI && throttleCode(apiErr.ErrorCode()),
		}
	case status >= http.StatusBadRequest:
		// 403 and the other client errors, unless the service names a throttle
		if isAPI && throttleCode(apiErr.ErrorCode()) {
			return &FetchError{Err: err, Reason: ReasonError, Retryable: true, Throttled: true}
		}

		return &FetchError{Err: err, Reason: ReasonDenied, Retryable: false}
	}

	// no HTTP answer: transport error, timeout, cancellation
	return &FetchError{Err: err, Reason: ReasonError, Retryable: true}
}

func throttleCode(code string) bool {
	switch code {
	case "SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded", "RequestTimeout":
		return true
	}

	return false
}

// isNotFound reports a missing object or version. A version id that does not exist is 404 NoSuchKey on the
// emulator and 400 InvalidArgument on AWS.
func isNotFound(err error, status int, withVersion bool) bool {
	_, noKey := errors.AsType[*types.NoSuchKey](err)
	if noKey || status == http.StatusNotFound {
		return true
	}

	apiErr, isAPI := errors.AsType[smithy.APIError](err)

	return withVersion && isAPI && apiErr.ErrorCode() == "InvalidArgument"
}

var _ Lister = (*S3Store)(nil)

// List implements [Lister] with one ListObjectsV2 request on the bucket of the store: the page has up to Limit keys
// (at most 1000) and its token is the continuation token of S3. The marker of an entry is its ETag and size together.
func (s *S3Store) List(ctx context.Context, req ListRequest) (ListPage, error) {
	client, err := s.provider.S3(ctx, s.connection)
	if err != nil {
		return ListPage{}, &FetchError{Err: err, Reason: ReasonDenied, Retryable: false}
	}

	input := &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), MaxKeys: aws.Int32(maxKeys(req.Limit))}
	if req.Prefix != "" {
		input.Prefix = aws.String(req.Prefix)
	}

	if req.Delimiter != "" {
		// the sub-folders (common prefixes) are not keys: they are ignored, the file kind does not descend either
		input.Delimiter = aws.String(req.Delimiter)
	}

	if req.Token != "" {
		input.ContinuationToken = aws.String(req.Token)
	}

	out, err := listPage(ctx, client, input)
	if err != nil {
		return ListPage{}, err
	}

	page := ListPage{Entries: make([]ListEntry, 0, len(out.Contents))}

	for i := range out.Contents {
		obj := &out.Contents[i]
		size := aws.ToInt64(obj.Size)
		etag := aws.ToString(obj.ETag)
		page.Entries = append(page.Entries, ListEntry{
			Key: aws.ToString(obj.Key), Marker: etag + "/" + strconv.FormatInt(size, 10), Size: size,
			Modified: wholeSecond(aws.ToTime(obj.LastModified)),
		})
	}

	if aws.ToBool(out.IsTruncated) {
		page.Next = aws.ToString(out.NextContinuationToken)
		if page.Next == "" || page.Next == req.Token {
			// a listing that repeats a token never ends: it is a failure of the store, not a long listing
			return ListPage{}, &FetchError{Err: ErrListLoop, Reason: ReasonError, Retryable: true}
		}
	}

	return page, nil
}

// CanHead implements [Lister]: S3 has HeadObject.
func (*S3Store) CanHead() bool { return true }

// Head implements [Lister] with one HeadObject request: the entry has the marker, size and modification time that
// ListObjectsV2 gives for the same object.
func (s *S3Store) Head(ctx context.Context, key string) (ListEntry, error) {
	client, err := s.provider.S3(ctx, s.connection)
	if err != nil {
		return ListEntry{}, &FetchError{Err: err, Reason: ReasonDenied, Retryable: false}
	}

	ctx, cancel := context.WithTimeout(ctx, DefaultRequestTimeout)
	defer cancel()

	out, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		return ListEntry{}, classifyS3(err, false)
	}

	size := aws.ToInt64(out.ContentLength)

	return ListEntry{
		Key: key, Marker: aws.ToString(out.ETag) + "/" + strconv.FormatInt(size, 10), Size: size,
		Modified: wholeSecond(aws.ToTime(out.LastModified)),
	}, nil
}

// wholeSecond is the time as every request of S3 can give it: HeadObject and GetObject carry it in the Last-Modified
// header, which has no fraction, and an endpoint that lists milliseconds (MinIO) would otherwise give another time for
// the same object by listing than by HEAD. The date of a flag set must be the same on every replica, whichever request
// each used.
func wholeSecond(when time.Time) time.Time { return when.Truncate(time.Second) }

// pageSize is the size of the page that a limit asks for.
func pageSize(limit int) int {
	if limit <= 0 || limit > MaxPage {
		return MaxPage
	}

	return limit
}

// maxKeys is the number of keys of a page of S3, from the limit of the request.
func maxKeys(limit int) int32 {
	size := pageSize(limit)
	if size > math.MaxInt32 || size < 0 {
		return MaxPage
	}

	return int32(size)
}

// ErrListLoop is the cause of a listing whose continuation token repeats.
var ErrListLoop = errors.New("manifestreader: the listing repeats a continuation token")

// listPage reads one page of a listing, bounded by the request timeout of the reader.
func listPage(ctx context.Context, client *s3.Client, input *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultRequestTimeout)
	defer cancel()

	out, err := client.ListObjectsV2(ctx, input)
	if err != nil {
		return nil, classifyS3(err, false)
	}

	return out, nil
}
