package s3store_test

import (
	"cmp"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

const (
	s3Conn   = "control"
	s3Bucket = "control-bucket"
	s3Prefix = "cp/"
	s3ETag   = `"9a0364b9e99bb480dd25e1f0284c8555"`
)

const (
	xmlHead         = `<?xml version="1.0" encoding="UTF-8"?>`
	noSuchKeyXML    = xmlHead + `<Error><Code>NoSuchKey</Code><Message>nope</Message></Error>`
	noSuchBucketXML = xmlHead + `<Error><Code>NoSuchBucket</Code><Message>nope</Message></Error>`
	deniedXML       = xmlHead + `<Error><Code>AccessDenied</Code><Message>no</Message></Error>`
	internalXML     = xmlHead + `<Error><Code>InternalError</Code><Message>x</Message></Error>`
	expiredTokenXML = xmlHead + `<Error><Code>ExpiredToken</Code><Message>x</Message></Error>`
	skewedXML       = xmlHead + `<Error><Code>RequestTimeTooSkewed</Code><Message>x</Message></Error>`
	slowDownXML     = xmlHead + `<Error><Code>SlowDown</Code><Message>x</Message></Error>`
)

// httpStep is one scripted answer of the transport.
const headerRetryAfter = "Retry-After"

type httpStep struct {
	err    error
	header http.Header
	body   string
	// contentLength overrides the Content-Length header (which is the body length otherwise).
	contentLength string
	status        int
}

// scriptedTransport answers in order and records the method, path and conditional header of every request.
type scriptedTransport struct {
	steps []httpStep
	seen  []seenRequest
	mu    sync.Mutex
}

type seenRequest struct {
	Query       url.Values
	Method      string
	Path        string
	IfNoneMatch string
}

type fixedProvider struct{ client *s3.Client }

// chunkedTransport answers 200 with a body of unknown length (no Content-Length, as a chunked answer).
type chunkedTransport struct{ body string }

func (s *scriptedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.seen = append(s.seen, seenRequest{
		Method:      req.Method,
		Path:        req.URL.Path,
		IfNoneMatch: req.Header.Get("If-None-Match"),
		Query:       parsedQuery(req.URL.RawQuery),
	})

	idx := len(s.seen) - 1
	if idx >= len(s.steps) {
		return nil, io.ErrUnexpectedEOF
	}

	cur := s.steps[idx]
	if cur.err != nil {
		return nil, cur.err
	}

	header := cur.header.Clone()
	if header == nil {
		header = http.Header{}
	}

	header.Set("Content-Length", cmp.Or(cur.contentLength, strconv.Itoa(len(cur.body))))

	return &http.Response{
		StatusCode: cur.status, Status: strconv.Itoa(cur.status) + " " + http.StatusText(cur.status), Header: header,
		Body: io.NopCloser(strings.NewReader(cur.body)), Request: req,
	}, nil
}

func (s *scriptedTransport) requests() []seenRequest {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]seenRequest(nil), s.seen...)
}

func s3Spec() *connection.S3Spec {
	return &connection.S3Spec{
		Endpoint: "http://s3.test", Region: "us-east-1", Bucket: s3Bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: secret.New(testsecret.Decode("QUtJRFRFU1Q=")),
			SecretAccessKey: secret.New(testsecret.Decode("c2VjcmV0LXRlc3Q=")),
		},
		Retry: connection.Retry{MaxAttempts: 3, MaxBackoff: time.Millisecond},
	}
}

func okAnswer(body string) httpStep {
	return httpStep{status: http.StatusOK, body: body, header: http.Header{etagHeader: {s3ETag}}}
}

func TestS3Store_Get(t *testing.T) {
	t.Parallel()

	wantPath := "/" + s3Bucket + "/" + s3Prefix + "flagset.yaml" // the key is fetched verbatim

	tests := []struct {
		wantErrIs    error
		wantFetchErr *objectstore.FetchError
		name         string
		etag         string
		wantObject   objectstore.Object
		steps        []httpStep
		wantRequests []seenRequest
		limit        int64
	}{
		{
			name:         "200 returns the bytes and the ETag, unconditional without an ETag",
			steps:        []httpStep{okAnswer("hello")},
			limit:        100,
			wantObject:   objectstore.Object{Bytes: []byte("hello"), ETag: s3ETag, Marker: s3ETag + "/5"},
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
		{
			name: "200 exactly at the limit", steps: []httpStep{okAnswer("hello")}, limit: 5,
			wantObject:   objectstore.Object{Bytes: []byte("hello"), ETag: s3ETag, Marker: s3ETag + "/5"},
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
		{
			name:      "304 is not modified, the request carries If-None-Match",
			steps:     []httpStep{{status: http.StatusNotModified}},
			etag:      s3ETag,
			limit:     100,
			wantErrIs: objectstore.ErrNotModified,
			wantRequests: []seenRequest{
				{Method: http.MethodGet, Path: wantPath, IfNoneMatch: s3ETag, Query: getQuery()},
			},
		},
		{
			name:         "404 NoSuchKey is not found and not retried",
			steps:        []httpStep{{status: http.StatusNotFound, body: noSuchKeyXML}},
			limit:        100,
			wantErrIs:    objectstore.ErrNotFound,
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
		{
			name: "404 without a body is not found", steps: []httpStep{{status: http.StatusNotFound}},
			limit: 100, wantErrIs: objectstore.ErrNotFound,
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
		{
			name:  "404 NoSuchBucket is a configuration problem, not a missing object",
			steps: []httpStep{{status: http.StatusNotFound, body: noSuchBucketXML}}, limit: 100,
			wantFetchErr: &objectstore.FetchError{Reason: objectstore.ReasonDenied},
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
		{
			name:         "403 is denied, not retryable, not retried",
			steps:        []httpStep{{status: http.StatusForbidden, body: deniedXML}},
			limit:        100,
			wantFetchErr: &objectstore.FetchError{Reason: objectstore.ReasonDenied},
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
		{
			name: "500 then 200: the SDK retries once",
			steps: []httpStep{
				{status: http.StatusInternalServerError, body: internalXML},
				okAnswer("hello"),
			},
			limit:      100,
			wantObject: objectstore.Object{Bytes: []byte("hello"), ETag: s3ETag, Marker: s3ETag + "/5"},
			wantRequests: []seenRequest{
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
			},
		},
		{
			name: "500 on every attempt is a retryable failure",
			steps: []httpStep{
				{
					status: http.StatusInternalServerError,
					body:   internalXML,
				},
				{status: http.StatusInternalServerError, body: internalXML},
				{status: http.StatusInternalServerError, body: internalXML},
			}, limit: 100,
			wantFetchErr: &objectstore.FetchError{Reason: objectstore.ReasonError, Retryable: true},
			wantRequests: []seenRequest{
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
			},
		},
		{
			name: "503 SlowDown on every attempt is retryable",
			steps: []httpStep{
				{
					status: http.StatusServiceUnavailable,
					body:   slowDownXML,
				},
				{status: http.StatusServiceUnavailable, body: slowDownXML},
				{status: http.StatusServiceUnavailable, body: slowDownXML},
			}, limit: 100,
			wantFetchErr: &objectstore.FetchError{Reason: objectstore.ReasonError, Retryable: true},
			wantRequests: []seenRequest{
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
			},
		},
		{
			name: "a throttle code on a 400 is retried and retryable",
			steps: []httpStep{
				{status: http.StatusBadRequest, body: slowDownXML}, {status: http.StatusBadRequest, body: slowDownXML},
				{status: http.StatusBadRequest, body: slowDownXML},
			}, limit: 100,
			wantFetchErr: &objectstore.FetchError{Reason: objectstore.ReasonError, Retryable: true},
			wantRequests: []seenRequest{
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
				{Method: http.MethodGet, Path: wantPath, Query: getQuery()},
			},
		},
		{
			name: "a body over the limit is rejected", steps: []httpStep{okAnswer("hello world")}, limit: 5,
			wantErrIs:    objectstore.ErrTooLarge,
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
		{
			name: "a zero limit accepts an empty body only", steps: []httpStep{okAnswer("")}, limit: 0,
			wantObject:   objectstore.Object{Bytes: []byte{}, ETag: s3ETag, Marker: s3ETag + "/0"},
			wantRequests: []seenRequest{{Method: http.MethodGet, Path: wantPath, Query: getQuery()}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Helper()

			t.Parallel()

			transport := &scriptedTransport{steps: tt.steps}
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set(s3Conn, s3Spec()))

			store := s3store.New(fac, s3Conn, s3Bucket)

			got, err := store.Get(
				t.Context(),
				objectstore.GetRequest{Key: s3Prefix + "flagset.yaml", ETag: tt.etag, Limit: tt.limit},
			)

			switch {
			case tt.wantErrIs != nil:
				require.ErrorIs(t, err, tt.wantErrIs)
				assert.Equal(t, objectstore.Object{}, got)
			case tt.wantFetchErr != nil:
				var fetchErr *objectstore.FetchError

				require.ErrorAs(t, err, &fetchErr)
				assert.Equal(t, tt.wantFetchErr.Reason, fetchErr.Reason)
				assert.Equal(t, tt.wantFetchErr.Retryable, fetchErr.Retryable)
				require.NotErrorIs(t, err, objectstore.ErrNotFound)
				require.NotErrorIs(t, err, objectstore.ErrNotModified)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.wantObject, got)
			}

			// never a HEAD, never a LIST: every request is a plain GetObject of the key
			reqs := transport.requests()
			assert.Equal(t, tt.wantRequests, reqs)

			for _, req := range reqs {
				assert.Equal(t, http.MethodGet, req.Method)
				assert.Equal(t, wantPath, req.Path, "the key and nothing that lists a prefix")
				assert.Equal(t, getQuery(), req.Query, "a plain GetObject: no list parameters")
			}
		})
	}
}

func TestS3Store_IfNoneMatchOnlyWithAnETag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		etag     string
		wantSent string
	}{
		{name: "no ETag, no header", etag: "", wantSent: ""},
		{name: "an ETag is sent as given", etag: s3ETag, wantSent: s3ETag},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Helper()

			t.Parallel()

			transport := &scriptedTransport{steps: []httpStep{okAnswer("x")}}
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set(s3Conn, s3Spec()))

			_, err := s3store.New(fac, s3Conn, s3Bucket).
				Get(t.Context(), objectstore.GetRequest{Key: "k", ETag: tt.etag, Limit: 10})
			require.NoError(t, err)

			assert.Equal(t, []seenRequest{{
				Method: http.MethodGet, Path: "/" + s3Bucket + "/k", IfNoneMatch: tt.wantSent, Query: getQuery(),
			}}, transport.requests(), "one GET of exactly the key, conditional only with an ETag")
		})
	}
}

func TestS3Store_Get_Failures(t *testing.T) {
	t.Parallel()

	const invalidArgumentXML = xmlHead + `<Error><Code>InvalidArgument</Code><Message>bad</Message></Error>`

	tests := []struct {
		wantIs error
		name   string
		// connection is the name of the connection the store reads through; s3Conn is the one the factory has.
		connection string
		wantReason string
		steps      []httpStep
		// cancelled cancels the context before the call.
		cancelled bool
		// wantFetchError is that the error is a FetchError with wantReason and wantRetryable; a cancelled context is
		// the error of the context itself.
		wantFetchError bool
		wantRetryable  bool
	}{
		{
			name: "a transport error is retryable", connection: s3Conn,
			steps: []httpStep{
				{err: io.ErrUnexpectedEOF}, {err: io.ErrUnexpectedEOF}, {err: io.ErrUnexpectedEOF},
			},
			wantFetchError: true, wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "an unknown connection is not retryable", connection: "nope",
			wantFetchError: true, wantReason: objectstore.ReasonDenied, wantIs: connection.ErrUnknownConnection,
		},
		{
			name: "a cancelled context", connection: s3Conn, steps: []httpStep{okAnswer("x")}, cancelled: true,
			wantIs: context.Canceled,
		},
		{
			name: "an invalid argument without a version is a denial", connection: s3Conn,
			steps:          []httpStep{{status: http.StatusBadRequest, body: invalidArgumentXML}},
			wantFetchError: true, wantReason: objectstore.ReasonDenied,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New(connection.WithRoundTripper(&scriptedTransport{steps: tt.steps}))
			require.NoError(t, fac.Set(s3Conn, s3Spec()))

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			_, err := s3store.New(fac, tt.connection, s3Bucket).Get(ctx, objectstore.GetRequest{Key: "k", Limit: 10})
			require.Error(t, err)

			if tt.wantIs != nil {
				require.ErrorIs(t, err, tt.wantIs)
			}

			if !tt.wantFetchError {
				return
			}

			var fetchErr *objectstore.FetchError

			require.ErrorAs(t, err, &fetchErr)
			assert.Equal(t, tt.wantReason, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
		})
	}
}

func TestS3Store_VersionID(t *testing.T) {
	t.Parallel()

	const invalidArgumentXML = xmlHead + `<Error><Code>InvalidArgument</Code><Message>Invalid version id</Message></Error>`

	tests := []struct {
		want  error
		name  string
		wantQ url.Values
		step  httpStep
	}{
		{
			name:  "the version id is sent as the versionId query parameter",
			step:  okAnswer("hi"),
			wantQ: getQuery("versionId", "v-1"),
		},
		{
			name:  "404 NoSuchKey for a version is not found",
			step:  httpStep{status: http.StatusNotFound, body: noSuchKeyXML},
			want:  objectstore.ErrNotFound,
			wantQ: getQuery("versionId", "v-1"),
		},
		{
			name:  "400 InvalidArgument for a version is also not found",
			step:  httpStep{status: http.StatusBadRequest, body: invalidArgumentXML},
			want:  objectstore.ErrNotFound,
			wantQ: getQuery("versionId", "v-1"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := &scriptedTransport{steps: []httpStep{tt.step}}
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set(s3Conn, s3Spec()))

			_, err := s3store.New(fac, s3Conn, s3Bucket).
				Get(t.Context(), objectstore.GetRequest{Key: "k", VersionID: "v-1", Limit: 10})

			if tt.want != nil {
				require.ErrorIs(t, err, tt.want)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, []seenRequest{{
				Method: http.MethodGet, Path: "/" + s3Bucket + "/k", Query: tt.wantQ,
			}}, transport.requests())
		})
	}
}

func TestS3Store_ContentLengthSizesTheBuffer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErrIs error
		name      string
		wantBytes string
		step      httpStep
		limit     int64
		wantFetch bool
	}{
		{
			name:      "a Content-Length over the limit is refused before reading",
			step:      okAnswer("hello world"),
			limit:     5,
			wantErrIs: objectstore.ErrTooLarge,
		},
		{
			name:      "a body shorter than its Content-Length is a broken transfer",
			step:      httpStep{status: 200, body: "hel", contentLength: "5"},
			limit:     5,
			wantFetch: true,
		},
		{name: "a body of the Content-Length", step: okAnswer("hello"), limit: 100, wantBytes: "hello"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := &scriptedTransport{steps: []httpStep{tt.step}}
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set(s3Conn, s3Spec()))

			got, err := s3store.New(fac, s3Conn, s3Bucket).
				Get(t.Context(), objectstore.GetRequest{Key: "k", Limit: tt.limit})

			switch {
			case tt.wantErrIs != nil:
				require.ErrorIs(t, err, tt.wantErrIs)
			case tt.wantFetch:
				var fetchErr *objectstore.FetchError

				require.ErrorAs(t, err, &fetchErr)
				assert.True(t, fetchErr.Retryable)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.wantBytes, string(got.Bytes))
				assert.Equal(t, len(tt.wantBytes), cap(got.Bytes), "one buffer of exactly the size")
			}
		})
	}
}

// parsedQuery parses a raw query; a query that does not parse is returned as one odd parameter, so that no
// comparison passes by accident.
func parsedQuery(raw string) url.Values {
	query, err := url.ParseQuery(raw)
	if err != nil {
		return url.Values{"unparsable": {raw}}
	}

	return query
}

func (f fixedProvider) S3(context.Context, string) (*s3.Client, error) { return f.client, nil }

// A listing that answers with the token it was given ends with a failure of the store, not with the timeout of the
// pass.
func TestS3Store_List_RepeatedToken(t *testing.T) {
	t.Parallel()

	var requests int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++

		w.Header().Set("Content-Type", "application/xml")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(`<?xml version="1.0"?><ListBucketResult><IsTruncated>true</IsTruncated>` +
			`<NextContinuationToken>same</NextContinuationToken></ListBucketResult>`))
	}))
	t.Cleanup(srv.Close)

	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(srv.URL), Region: "us-east-1", UsePathStyle: true,
		Credentials:      credentials.NewStaticCredentialsProvider("a", "b", ""),
		RetryMaxAttempts: 1,
	})

	store := s3store.New(fixedProvider{client: client}, "src", "bucket")

	first, err := store.List(t.Context(), objectstore.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Equal(t, "same", first.Next)

	_, err = store.List(t.Context(), objectstore.ListRequest{Limit: 10, Token: first.Next})
	require.ErrorIs(t, err, storekit.ErrListLoop)

	fetch := &objectstore.FetchError{}
	require.ErrorAs(t, err, &fetch)
	assert.True(t, fetch.Retryable)
	assert.LessOrEqual(t, requests, 3)
}

func attempts3(step httpStep) []httpStep {
	out := make([]httpStep, 3)
	for i := range out {
		out[i] = step
	}

	return out
}

// TestS3Store_ClassificationOfFailures is the table the conformance suite cannot run on the emulator (it does
// not throttle): the classification of each failed answer, with the throttle flag the reader backs off on.
func TestS3Store_ClassificationOfFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantReason    string
		steps         []httpStep
		wantAsked     time.Duration // the Retry-After the reader is told
		wantRetryable bool
		wantThrottled bool
	}{
		{
			name: "503 SlowDown with Retry-After", wantReason: objectstore.ReasonError,
			steps: attempts3(httpStep{
				status: http.StatusServiceUnavailable, body: slowDownXML,
				header: http.Header{headerRetryAfter: {"7"}},
			}),
			wantRetryable: true, wantThrottled: true, wantAsked: 7 * time.Second,
		},
		{
			name: "403 SlowDown with Retry-After", wantReason: objectstore.ReasonError,
			steps: attempts3(httpStep{
				status: http.StatusForbidden, body: slowDownXML, header: http.Header{headerRetryAfter: {"9"}},
			}),
			wantRetryable: true, wantThrottled: true, wantAsked: 9 * time.Second,
		},
		{
			name: "429 is throttled and retryable", wantReason: objectstore.ReasonError,
			steps:         attempts3(httpStep{status: http.StatusTooManyRequests, body: slowDownXML}),
			wantRetryable: true, wantThrottled: true,
		},
		{
			name: "403 with the code SlowDown is throttled, not denied", wantReason: objectstore.ReasonError,
			steps:         attempts3(httpStep{status: http.StatusForbidden, body: slowDownXML}),
			wantRetryable: true, wantThrottled: true,
		},
		{
			name: "503 SlowDown is throttled", wantReason: objectstore.ReasonError,
			steps:         attempts3(httpStep{status: http.StatusServiceUnavailable, body: slowDownXML}),
			wantRetryable: true, wantThrottled: true,
		},
		{
			name: "500 InternalError is retryable and not throttled", wantReason: objectstore.ReasonError,
			steps:         attempts3(httpStep{status: http.StatusInternalServerError, body: internalXML}),
			wantRetryable: true,
		},
		{
			name: "400 ExpiredToken is retryable, not denied", wantReason: objectstore.ReasonError,
			steps:         attempts3(httpStep{status: http.StatusBadRequest, body: expiredTokenXML}),
			wantRetryable: true,
		},
		{
			name: "403 RequestTimeTooSkewed is retryable, not denied", wantReason: objectstore.ReasonError,
			steps:         attempts3(httpStep{status: http.StatusForbidden, body: skewedXML}),
			wantRetryable: true,
		},
		{
			name: "403 AccessDenied is denied", wantReason: objectstore.ReasonDenied,
			steps: []httpStep{{status: http.StatusForbidden, body: deniedXML}},
		},
		{
			name: "404 NoSuchBucket is a configuration problem", wantReason: objectstore.ReasonDenied,
			steps: []httpStep{{status: http.StatusNotFound, body: noSuchBucketXML}},
		},
		{
			name:       "301 MovedPermanently is denied and not retryable",
			wantReason: objectstore.ReasonDenied,
			steps: []httpStep{{
				status: http.StatusMovedPermanently,
				body:   xmlHead + `<Error><Code>MovedPermanently</Code></Error>`,
			}},
		},
		{
			name:       "308 PermanentRedirect is denied and not retryable",
			wantReason: objectstore.ReasonDenied,
			steps: []httpStep{{
				status: http.StatusPermanentRedirect,
				body:   xmlHead + `<Error><Code>PermanentRedirect</Code></Error>`,
			}},
		},
		{
			name:       "400 PermanentRedirect is denied and not retryable",
			wantReason: objectstore.ReasonDenied,
			steps: []httpStep{{
				status: http.StatusBadRequest,
				body:   xmlHead + `<Error><Code>PermanentRedirect</Code></Error>`,
			}},
		},
		{
			name:       "400 RequestTimeout is retryable and not throttled",
			wantReason: objectstore.ReasonError,
			steps: attempts3(httpStep{
				status: http.StatusBadRequest,
				body:   xmlHead + `<Error><Code>RequestTimeout</Code></Error>`,
			}),
			wantRetryable: true,
			wantThrottled: false,
		},
		{
			name: "400 RequestTimeout with Retry-After", wantReason: objectstore.ReasonError,
			steps: attempts3(httpStep{
				status: http.StatusBadRequest, body: xmlHead + `<Error><Code>RequestTimeout</Code></Error>`,
				header: http.Header{headerRetryAfter: {"11"}},
			}),
			wantRetryable: true, wantAsked: 11 * time.Second,
		},
		{
			name: "400 ExpiredToken with Retry-After", wantReason: objectstore.ReasonError,
			steps: attempts3(httpStep{
				status: http.StatusBadRequest, body: xmlHead + `<Error><Code>ExpiredToken</Code></Error>`,
				header: http.Header{headerRetryAfter: {"12"}},
			}),
			wantRetryable: true, wantAsked: 12 * time.Second,
		},
		{
			name: "400 RequestTimeTooSkewed with Retry-After", wantReason: objectstore.ReasonError,
			steps: attempts3(httpStep{
				status: http.StatusBadRequest, body: xmlHead + `<Error><Code>RequestTimeTooSkewed</Code></Error>`,
				header: http.Header{headerRetryAfter: {"13"}},
			}),
			wantRetryable: true, wantAsked: 13 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := &scriptedTransport{steps: tt.steps}
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set(s3Conn, s3Spec()))

			obj, err := s3store.New(fac, s3Conn, s3Bucket).
				Get(t.Context(), objectstore.GetRequest{Key: "k", Limit: 10})
			assert.Equal(t, objectstore.Object{}, obj)

			var fetchErr *objectstore.FetchError

			require.ErrorAs(t, err, &fetchErr)
			assert.Equal(t, tt.wantReason, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
			assert.Equal(t, tt.wantThrottled, fetchErr.Throttled)
			assert.Equal(t, tt.wantAsked, fetchErr.RetryAfter)
		})
	}
}

func (c chunkedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK, Status: "200 OK", Header: http.Header{etagHeader: {s3ETag}},
		Body: io.NopCloser(strings.NewReader(c.body)), ContentLength: -1, Request: req,
	}, nil
}

// TestS3Store_LimitsWithoutAndWithContentLength: the limit holds for a body of unknown length, and a limit that
// is not positive admits the empty object only.
func TestS3Store_LimitsWithoutAndWithContentLength(t *testing.T) {
	t.Parallel()

	tests := []struct {
		transport http.RoundTripper
		wantErr   error
		name      string
		wantBody  string
		limit     int64
	}{
		{
			name:      "no Content-Length, at the limit",
			transport: chunkedTransport{helloBody},
			limit:     5,
			wantBody:  helloBody,
		},
		{
			name:      "no Content-Length, one over",
			transport: chunkedTransport{helloBody},
			limit:     4,
			wantErr:   objectstore.ErrTooLarge,
		},
		{
			name:      "no Content-Length, far over",
			transport: chunkedTransport{strings.Repeat("x", 1000)},
			limit:     3,
			wantErr:   objectstore.ErrTooLarge,
		},
		{name: "no Content-Length, empty at zero", transport: chunkedTransport{""}, limit: 0},
		{
			name:      "no Content-Length, one byte at zero",
			transport: chunkedTransport{"x"},
			limit:     0,
			wantErr:   objectstore.ErrTooLarge,
		},
		{name: "no Content-Length, empty at a negative limit", transport: chunkedTransport{""}, limit: -1},
		{
			name:      "no Content-Length, one byte at a negative limit",
			transport: chunkedTransport{"x"},
			limit:     -5,
			wantErr:   objectstore.ErrTooLarge,
		},
		{
			name:      "Content-Length 0, empty at a negative limit",
			transport: &scriptedTransport{steps: []httpStep{okAnswer("")}}, limit: -1,
		},
		{
			name: "Content-Length 1, one byte at a negative limit",
			transport: &scriptedTransport{
				steps: []httpStep{okAnswer("x")},
			},
			limit:   -1,
			wantErr: objectstore.ErrTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New(connection.WithRoundTripper(tt.transport))
			require.NoError(t, fac.Set(s3Conn, s3Spec()))

			obj, err := s3store.New(fac, s3Conn, s3Bucket).
				Get(t.Context(), objectstore.GetRequest{Key: "k", Limit: tt.limit})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, objectstore.Object{}, obj)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, string(obj.Bytes))
			assert.Equal(t, s3ETag, obj.ETag)
			assert.Equal(t, len(obj.Bytes), cap(obj.Bytes), "a buffer of exactly the size of the body")
			assert.LessOrEqual(t, int64(cap(obj.Bytes)), max(tt.limit, 0), "nothing retained beyond the limit")
		})
	}
}

func TestS3Store_Check(t *testing.T) {
	t.Parallel()

	errStep := func(status int, code string) httpStep {
		return httpStep{status: status, body: xmlHead + "<Error><Code>" + code + "</Code></Error>"}
	}

	tests := []struct {
		name      string
		wantClass connectcheck.Class
		step      httpStep
		missing   bool
		wantOK    bool
	}{
		{name: "200 OK succeeds", step: httpStep{status: http.StatusOK}, wantOK: true},
		{
			name:      "404 NoSuchBucket is not found",
			step:      errStep(http.StatusNotFound, "NoSuchBucket"),
			wantClass: connectcheck.ClassNotFound,
		},
		{
			name:      "301 MovedPermanently is not found",
			step:      errStep(http.StatusMovedPermanently, "MovedPermanently"),
			wantClass: connectcheck.ClassNotFound,
		},
		{
			name:      "308 PermanentRedirect is not found",
			step:      errStep(http.StatusPermanentRedirect, "PermanentRedirect"),
			wantClass: connectcheck.ClassNotFound,
		},
		{
			name:      "403 AccessDenied is permission",
			step:      errStep(http.StatusForbidden, "AccessDenied"),
			wantClass: connectcheck.ClassPermission,
		},
		{
			name:      "403 InvalidAccessKeyId is auth",
			step:      errStep(http.StatusForbidden, "InvalidAccessKeyId"),
			wantClass: connectcheck.ClassAuth,
		},
		{
			name:      "401 Unauthorized is auth",
			step:      httpStep{status: http.StatusUnauthorized},
			wantClass: connectcheck.ClassAuth,
		},
		{
			name:      "500 InternalError is other",
			step:      errStep(http.StatusInternalServerError, "InternalError"),
			wantClass: connectcheck.ClassOther,
		},
		{
			name:      "missing connection is other",
			missing:   true,
			wantClass: connectcheck.ClassOther,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := &scriptedTransport{steps: attempts3(tt.step)}
			fac := connection.New(connection.WithRoundTripper(transport))

			if !tt.missing {
				require.NoError(t, fac.Set(s3Conn, s3Spec()))
			}

			err := s3store.New(fac, s3Conn, s3Bucket).Check(t.Context())
			if tt.wantOK {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Equal(t, tt.wantClass, connectcheck.ClassOf(err))
		})
	}
}
