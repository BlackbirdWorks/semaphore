package s3store

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/awsnotmodified"
)

// requestTimeout bounds every request of the store.
const requestTimeout = 60 * time.Second

// ErrS3Held is the cause of the answer of a request that the store did not send, as it keeps a wait that the service
// asked for (see [Store]). It is for [errors.Is]; the reader reports only the reason.
var ErrS3Held = errors.New("objectstore: s3 requests throttled by the service, waiting")

var _ objectstore.ObjectStore = (*Store)(nil)

var _ objectstore.Lister = (*Store)(nil)

// S3Provider gives the S3 client of a named connection. The connection factory (internal/connection) implements it.
// The store asks on every call, so a client the factory replaced after a reload is picked up and there is never a
// second client for the connection.
type S3Provider interface {
	S3(ctx context.Context, name string) (*s3.Client, error)
}

// Store is an [objectstore.ObjectStore] on the S3 client of a connection. It issues GetObject for reads, ListObjectsV2
// for listings and HeadObject for the description of one key.
//
// A throttling answer (429, 503 or a throttle code) that asks for a wait (Retry-After) closes the store for that long:
// until then every Get, List and Head returns a retryable throttling error with the time that is left, Check fails
// with [connectcheck.ClassWaiting], and none of them sends a request. A Retry-After of another answer closes nothing.
// The
// wait is kept in full; a later end extends it and an earlier one never shortens it. Stores of other connections are
// not held.
type Store struct {
	objectstore.NoLifecycle

	provider   S3Provider
	now        func() time.Time
	wait       storekit.Hold // on [Store.elapsed]
	connection string
	bucket     string
}

// Option sets an optional seam of a [Store].
type Option func(*Store)

// WithClock sets the clock of the wait that the service asks for; nil means [clock.Now] for the dates and [clock.Mono]
// for the wait itself. A clock that is set is read for both.
func WithClock(now func() time.Time) Option {
	return func(s *Store) { s.now = now }
}

// New returns the store of bucket on the connection named connectionName. Keys are absolute bucket keys,
// as the publisher writes them (a key prefix is applied by the publisher only): the store fetches exactly the key
// it is given and never adds a prefix.
func New(provider S3Provider, connectionName, bucket string, opts ...Option) *Store {
	s := &Store{provider: provider, connection: connectionName, bucket: bucket}
	for _, opt := range opts {
		opt(s)
	}

	return s
}

// Get implements [objectstore.ObjectStore] with GetObject, IfNoneMatch and VersionId. The body is read into one buffer
// sized from the Content-Length (or from the limit when the answer has none), never beyond the limit.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	err := s.held(ctx)
	if err != nil {
		return objectstore.Object{}, err
	}

	client, err := s.provider.S3(ctx, s.connection)
	if err != nil {
		// the connection is unknown or not S3: a configuration problem, not a transient one
		return objectstore.Object{}, &objectstore.FetchError{
			Err:       err,
			Reason:    objectstore.ReasonDenied,
			Retryable: false,
		}
	}

	input := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(req.Key)}
	if req.ETag != "" {
		input.IfNoneMatch = aws.String(req.ETag)
	}

	if req.VersionID != "" {
		input.VersionId = aws.String(req.VersionID)
	}

	limit := max(req.Limit, 0) // a negative limit is a zero one: see objectstore.GetRequest.Limit

	// the bound covers the headers and the body: the context lives until the body is read, and ends with the call
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	out, err := client.GetObject(ctx, input)
	if err != nil {
		return objectstore.Object{}, s.failed(err, req.VersionID != "")
	}

	//nolint:errcheck // best-effort HTTP body close after reading or on error path
	defer func() { _ = out.Body.Close() }()

	buf, err := storekit.ReadBody(out.Body, out.ContentLength, limit)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("s3 object: %w", err)
	}

	etag := aws.ToString(out.ETag)

	return objectstore.Object{
		Bytes: buf, ETag: etag, Marker: etag + "/" + strconv.FormatInt(int64(len(buf)), 10),
		Modified: aws.ToTime(out.LastModified),
	}, nil
}

// classifyS3 maps an SDK error to the results of [objectstore.ObjectStore]. The 304 comes first: the SDK reports it as
// an error and it is not one.
func classifyS3(err error, withVersion bool, now time.Time) error {
	if awsnotmodified.Is(err) {
		return objectstore.ErrNotModified
	}

	status := 0

	var wait time.Duration // the Retry-After of the answer, where the service gives one

	if respErr, found := errors.AsType[*awshttp.ResponseError](err); found {
		status = respErr.HTTPStatusCode()
		if respErr.Response != nil && respErr.Response.Response != nil {
			wait = storekit.RetryAfterAt(respErr.Response.Header.Get("Retry-After"), now)
		}
	}

	// a missing bucket is a 404 too, but it is the configuration that is wrong, not the object that is missing
	apiErr, isAPI := errors.AsType[smithy.APIError](err)
	if isAPI && apiErr.ErrorCode() == "NoSuchBucket" {
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied, Retryable: false}
	}

	if isNotFound(err, status, withVersion) {
		return objectstore.ErrNotFound
	}

	switch {
	case isRedirectError(status, apiErr, isAPI):
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied, Retryable: false}
	case status == http.StatusTooManyRequests, status >= http.StatusInternalServerError:
		return &objectstore.FetchError{
			Err: err, Reason: objectstore.ReasonError, Retryable: true,
			Throttled:  status == http.StatusTooManyRequests || isAPI && throttleCode(apiErr.ErrorCode()),
			RetryAfter: wait,
		}
	case status >= http.StatusBadRequest:
		return classifyClientError(err, apiErr, isAPI, wait)
	}

	// no HTTP answer: transport error, timeout, cancellation
	return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
}

func isRedirectError(status int, apiErr smithy.APIError, isAPI bool) bool {
	return status == http.StatusMovedPermanently ||
		status == http.StatusPermanentRedirect ||
		(isAPI && apiErr.ErrorCode() == "PermanentRedirect")
}

// refreshCode is an answer that says the signature was not accepted for a reason that passes: the credentials were
// renewed by the provider, or the clock of the host was set right.
func refreshCode(code string) bool {
	switch code {
	case "ExpiredToken", "RequestTimeTooSkewed":
		return true
	}

	return false
}

// classifyClientError maps a 4xx answer: 403 and the other client errors are a denial, unless the service names a
// throttle, or says that the signature will be good again (renewed credentials, a clock set right).
func classifyClientError(err error, apiErr smithy.APIError, isAPI bool, wait time.Duration) error {
	switch {
	case isAPI && throttleCode(apiErr.ErrorCode()):
		return &objectstore.FetchError{
			Err: err, Reason: objectstore.ReasonError, Retryable: true, Throttled: true, RetryAfter: wait,
		}
	case isAPI && refreshCode(apiErr.ErrorCode()):
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true, RetryAfter: wait}
	case isAPI && apiErr.ErrorCode() == "RequestTimeout":
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true, RetryAfter: wait}
	}

	return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied, Retryable: false}
}

func throttleCode(code string) bool {
	switch code {
	case "SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded":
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

// List implements [objectstore.Lister] with one ListObjectsV2 request on the bucket of the store: the page has up to
// Limit keys (at most 1000) and its token is the continuation token of S3. The marker of an entry is its ETag and size
// together.
func (s *Store) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	err := s.held(ctx)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	client, err := s.provider.S3(ctx, s.connection)
	if err != nil {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err:       err,
			Reason:    objectstore.ReasonDenied,
			Retryable: false,
		}
	}

	input := &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), MaxKeys: aws.Int32(storekit.PageSize32(req.Limit))}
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

	out, err := s.listPage(ctx, client, input)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	page := objectstore.ListPage{Entries: make([]objectstore.ListEntry, 0, len(out.Contents))}

	for i := range out.Contents {
		obj := &out.Contents[i]
		size := aws.ToInt64(obj.Size)
		etag := aws.ToString(obj.ETag)
		page.Entries = append(page.Entries, objectstore.ListEntry{
			Key: aws.ToString(obj.Key), Marker: etag + "/" + strconv.FormatInt(size, 10), Size: size,
			Modified: storekit.WholeSecond(aws.ToTime(obj.LastModified)),
		})
	}

	if aws.ToBool(out.IsTruncated) {
		page.Next = aws.ToString(out.NextContinuationToken)

		err = storekit.CheckNextToken(req.Token, page.Next)
		if err != nil {
			return objectstore.ListPage{}, fmt.Errorf("list objects: %w", err)
		}
	}

	return page, nil
}

// CanHead implements [objectstore.Lister]: S3 has HeadObject.
func (*Store) CanHead() bool { return true }

// Head implements [objectstore.Lister] with one HeadObject request: the entry has the marker, size and modification
// time that ListObjectsV2 gives for the same object.
func (s *Store) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	err := s.held(ctx)
	if err != nil {
		return objectstore.ListEntry{}, err
	}

	client, err := s.provider.S3(ctx, s.connection)
	if err != nil {
		return objectstore.ListEntry{}, &objectstore.FetchError{
			Err:       err,
			Reason:    objectstore.ReasonDenied,
			Retryable: false,
		}
	}

	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	out, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		return objectstore.ListEntry{}, s.failed(err, false)
	}

	size := aws.ToInt64(out.ContentLength)

	return objectstore.ListEntry{
		Key: key, Marker: aws.ToString(out.ETag) + "/" + strconv.FormatInt(size, 10), Size: size,
		Modified: storekit.WholeSecond(aws.ToTime(out.LastModified)),
	}, nil
}

// current is the time of the store.
func (s *Store) current() time.Time {
	if s.now != nil {
		return s.now()
	}

	return clock.Now()
}

// elapsed is the time of the wait: elapsed time, which a step of the system clock does not change.
func (s *Store) elapsed() time.Time {
	if s.now != nil {
		return s.now()
	}

	return clock.Mono()
}

// held is the error of a request that the wait of the service stops, else nil. A call whose context ended gets that.
func (s *Store) held(ctx context.Context) error {
	refused := s.wait.Refuse(s.elapsed(), s.current())
	if refused == nil {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("fetch object: %w", storekit.Interrupted(err))
	}

	return fmt.Errorf("fetch object: %w", refused)
}

// failed maps an SDK error and holds the store for the wait the answer asked for.
func (s *Store) failed(err error, withVersion bool) error {
	out := classifyS3(err, withVersion, s.current())

	if fetch, ok := errors.AsType[*objectstore.FetchError](out); ok && throttleAnswer(err) {
		s.wait.Extend(s.elapsed(), fetch.RetryAfter, ErrS3Held)
	}

	return out
}

// throttleAnswer tells whether the SDK error is a throttling answer: 429, 503 or a throttle code of the service. Only
// such an answer holds the store.
func throttleAnswer(err error) bool {
	if respErr, found := errors.AsType[*awshttp.ResponseError](err); found {
		switch respErr.HTTPStatusCode() {
		case http.StatusTooManyRequests, http.StatusServiceUnavailable:
			return true
		}
	}

	apiErr, isAPI := errors.AsType[smithy.APIError](err)

	return isAPI && throttleCode(apiErr.ErrorCode())
}

// listPage reads one page of a listing, bounded by the request timeout of the reader.
func (s *Store) listPage(
	ctx context.Context, client *s3.Client, input *s3.ListObjectsV2Input,
) (*s3.ListObjectsV2Output, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	out, err := client.ListObjectsV2(ctx, input)
	if err != nil {
		return nil, s.failed(err, false)
	}

	return out, nil
}
