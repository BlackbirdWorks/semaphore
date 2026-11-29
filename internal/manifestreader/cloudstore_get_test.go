package manifestreader_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// wantGet is the outcome of one Get: a sentinel, or a FetchError with its fields, or an object.
type wantGet struct {
	sentinel   error
	reason     string
	etag       string
	body       string
	retryAfter time.Duration
	retryable  bool
	throttled  bool
}

func assertGet(t *testing.T, want *wantGet, obj manifestreader.Object, err error) {
	t.Helper()

	switch {
	case want.sentinel != nil:
		require.ErrorIs(t, err, want.sentinel)
		assert.Equal(t, manifestreader.Object{}, obj)
	case want.reason != "":
		fetchErr, ok := errors.AsType[*manifestreader.FetchError](err)
		require.True(t, ok, "%v", err)
		assert.Equal(t, want.reason, fetchErr.Reason)
		assert.Equal(t, want.retryable, fetchErr.Retryable)
		assert.Equal(t, want.throttled, fetchErr.Throttled)
		assert.Equal(t, want.retryAfter, fetchErr.RetryAfter)
		assert.Equal(t, manifestreader.Object{}, obj)
	default:
		require.NoError(t, err)
		assert.Equal(t, manifestreader.Object{ETag: want.etag, Bytes: []byte(want.body)}, obj)
	}
}

// answer is a fixed answer of a test server.
type answer struct {
	headers map[string]string
	body    string
	status  int
}

func (a answer) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	for name, value := range a.headers {
		w.Header().Set(name, value)
	}

	w.WriteHeader(a.status)
	_, _ = w.Write([]byte(a.body))
}

func gcsStoreOn(t *testing.T, handler http.Handler) *manifestreader.GCSStore {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := manifestreader.NewGCSStore(t.Context(), &manifestreader.GCSStoreConfig{
		Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	return store
}

func azStoreOn(t *testing.T, handler http.Handler) *manifestreader.AzureBlobStore {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := manifestreader.NewAzureBlobStore(&manifestreader.AzureBlobStoreConfig{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: manifestreader.NewSecret(azKey()),
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return store
}

const (
	hdrRetryAfter = "Retry-After"
	hdrGeneration = "X-Goog-Generation"
	tagOne        = `"0x1"`
	jsonNoBucket  = `{"error":{"code":404,"message":"The specified bucket does not exist."}}`
	xmlCode       = "x-ms-error-code"
)

func TestGCSStore_Get(t *testing.T) {
	t.Parallel()

	generation := map[string]string{hdrGeneration: "7"}
	cond := manifestreader.GetRequest{Key: keyYAML, ETag: "7", Limit: 100}
	plain := manifestreader.GetRequest{Key: keyYAML, Limit: 100}

	tests := []struct {
		name string
		resp answer
		req  manifestreader.GetRequest
		want wantGet
	}{
		{
			name: "ok",
			resp: answer{status: 200, body: bodyABC, headers: generation},
			req:  plain,
			want: wantGet{etag: "7", body: bodyABC},
		},
		{
			name: "304 for a condition",
			resp: answer{status: 304},
			req:  cond,
			want: wantGet{sentinel: manifestreader.ErrNotModified},
		},
		{
			name: "304 without a condition", resp: answer{status: 304}, req: plain,
			want: wantGet{reason: manifestreader.ReasonError},
		},
		{
			name: "an ETag that is no generation is no condition",
			resp: answer{status: 200, body: bodyABC, headers: generation},
			req: manifestreader.GetRequest{
				Key:   keyYAML,
				ETag:  "\"abc\"",
				Limit: 100,
			},
			want: wantGet{etag: "7", body: bodyABC},
		},
		{
			name: "200 with the held generation",
			resp: answer{status: 200, body: bodyABC, headers: generation},
			req:  cond,
			want: wantGet{sentinel: manifestreader.ErrNotModified},
		},
		{
			name: "200 without a generation", resp: answer{status: 200, body: bodyABC}, req: plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true},
		},
		{
			name: "404 for the object",
			resp: answer{status: 404, body: `{"error":{"code":404,"message":"No such object: b/o"}}`},
			req:  plain,
			want: wantGet{sentinel: manifestreader.ErrNotFound},
		},
		{
			name: "404 for the bucket",
			resp: answer{
				status:  404,
				body:    jsonNoBucket,
				headers: map[string]string{hdrContentType: "application/json"},
			},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonDenied},
		},
		{name: "403", resp: answer{status: 403}, req: plain, want: wantGet{reason: manifestreader.ReasonDenied}},
		{name: "401", resp: answer{status: 401}, req: plain, want: wantGet{reason: manifestreader.ReasonDenied}},
		{name: "400", resp: answer{status: 400}, req: plain, want: wantGet{reason: manifestreader.ReasonDenied}},
		{
			name: "429 with a wait",
			resp: answer{status: 429, headers: map[string]string{hdrRetryAfter: "12"}},
			req:  plain,
			want: wantGet{
				reason:     manifestreader.ReasonError,
				retryable:  true,
				throttled:  true,
				retryAfter: 12 * time.Second,
			},
		},
		{
			name: "429 with a wait over the bound",
			resp: answer{status: 429, headers: map[string]string{hdrRetryAfter: "99999"}},
			req:  plain,
			want: wantGet{
				reason:     manifestreader.ReasonError,
				retryable:  true,
				throttled:  true,
				retryAfter: manifestreader.MaxCloudRetryAfter,
			},
		},
		{
			name: "429 with no wait", resp: answer{status: 429}, req: plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true, throttled: true},
		},
		{
			name: "503 with a wait",
			resp: answer{status: 503, headers: map[string]string{hdrRetryAfter: "5"}},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true, retryAfter: 5 * time.Second},
		},
		{
			name: "500",
			resp: answer{status: 500},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true},
		},
		{
			name: "408",
			resp: answer{status: 408},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true},
		},
		{
			name: "body over the limit",
			resp: answer{status: 200, body: strings.Repeat("x", 11), headers: generation},
			req: manifestreader.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: wantGet{sentinel: manifestreader.ErrTooLarge},
		},
		{
			name: "body at the limit",
			resp: answer{status: 200, body: strings.Repeat("x", 10), headers: generation},
			req: manifestreader.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: wantGet{etag: "7", body: strings.Repeat("x", 10)},
		},
		{
			name: "a version that is no generation",
			resp: answer{status: 200, headers: generation},
			req: manifestreader.GetRequest{
				Key:       keyYAML,
				VersionID: bodyABC,
				Limit:     10,
			},
			want: wantGet{sentinel: manifestreader.ErrNotFound},
		},
		{
			name: "an unclean key",
			resp: answer{status: 200, headers: generation},
			req: manifestreader.GetRequest{
				Key:   "../m.yaml",
				Limit: 10,
			},
			want: wantGet{reason: manifestreader.ReasonDenied},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := gcsStoreOn(t, tt.resp).Get(t.Context(), tt.req)
			assertGet(t, &tt.want, obj, err)
		})
	}
}

func TestAzureBlobStore_Get(t *testing.T) {
	t.Parallel()

	tag := map[string]string{"ETag": tagOne}
	cond := manifestreader.GetRequest{Key: keyYAML, ETag: tagOne, Limit: 100}
	plain := manifestreader.GetRequest{Key: keyYAML, Limit: 100}
	code := func(name string) map[string]string { return map[string]string{xmlCode: name} }

	tests := []struct {
		name string
		resp answer
		req  manifestreader.GetRequest
		want wantGet
	}{
		{
			name: "ok",
			resp: answer{status: 200, body: bodyABC, headers: tag},
			req:  plain,
			want: wantGet{etag: tagOne, body: bodyABC},
		},
		{
			name: "304 for a condition",
			resp: answer{status: 304},
			req:  cond,
			want: wantGet{sentinel: manifestreader.ErrNotModified},
		},
		{
			name: "304 without a condition",
			resp: answer{status: 304},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonError},
		},
		{
			name: "200 with the held ETag",
			resp: answer{status: 200, body: bodyABC, headers: tag},
			req:  cond,
			want: wantGet{sentinel: manifestreader.ErrNotModified},
		},
		{
			name: "200 without an ETag", resp: answer{status: 200, body: bodyABC}, req: plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true},
		},
		{
			name: "blob not found",
			resp: answer{status: 404, headers: code("BlobNotFound")},
			req:  plain,
			want: wantGet{sentinel: manifestreader.ErrNotFound},
		},
		{
			name: "container not found",
			resp: answer{status: 404, headers: code("ContainerNotFound")},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonDenied},
		},
		{
			name: "403",
			resp: answer{status: 403, headers: code("AuthorizationFailure")},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonDenied},
		},
		{
			name: "401",
			resp: answer{status: 401, headers: code("AuthenticationFailed")},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonDenied},
		},
		{
			name: "429 with a wait",
			resp: answer{status: 429, headers: map[string]string{hdrRetryAfter: "12"}},
			req:  plain,
			want: wantGet{
				reason:     manifestreader.ReasonError,
				retryable:  true,
				throttled:  true,
				retryAfter: 12 * time.Second,
			},
		},
		{
			name: "503 ServerBusy",
			resp: answer{status: 503, headers: map[string]string{xmlCode: "ServerBusy", hdrRetryAfter: "30"}},
			req:  plain,
			want: wantGet{
				reason:     manifestreader.ReasonError,
				retryable:  true,
				throttled:  true,
				retryAfter: 30 * time.Second,
			},
		},
		{
			name: "503 without a code",
			resp: answer{status: 503},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true},
		},
		{
			name: "500",
			resp: answer{status: 500},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonError, retryable: true},
		},
		{
			name: "body over the limit",
			resp: answer{status: 200, body: strings.Repeat("x", 11), headers: tag},
			req: manifestreader.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: wantGet{sentinel: manifestreader.ErrTooLarge},
		},
		{
			name: "an unknown version",
			resp: answer{status: 400, headers: code("InvalidQueryParameterValue")},
			req: manifestreader.GetRequest{
				Key:       keyYAML,
				VersionID: "nope",
				Limit:     10,
			},
			want: wantGet{sentinel: manifestreader.ErrNotFound},
		},
		{
			name: "a 400 without a version",
			resp: answer{status: 400},
			req:  plain,
			want: wantGet{reason: manifestreader.ReasonDenied},
		},
		{
			name: "an unclean key",
			resp: answer{status: 200, headers: tag},
			req: manifestreader.GetRequest{
				Key:   keyUnclean,
				Limit: 10,
			},
			want: wantGet{reason: manifestreader.ReasonDenied},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := azStoreOn(t, tt.resp).Get(t.Context(), tt.req)
			assertGet(t, &tt.want, obj, err)
		})
	}
}

// TestCloudStore_Requests: what the stores send, asserted on the wire.
func TestCloudStore_Requests(t *testing.T) {
	t.Parallel()

	type seen struct {
		path, query, ifNoneMatch string
		auth                     bool
	}

	record := func(out chan<- seen, status int, headers map[string]string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			out <- seen{
				path: r.URL.EscapedPath(), query: r.URL.RawQuery, ifNoneMatch: r.Header.Get("If-None-Match"),
				auth: r.Header.Get("Authorization") != "",
			}

			answer{status: status, headers: headers}.ServeHTTP(w, r)
		})
	}

	tests := []struct {
		name  string
		build func(t *testing.T, handler http.Handler) manifestreader.ObjectStore
		req   manifestreader.GetRequest
		head  map[string]string
		want  seen
	}{
		{
			name: "gcs prefix, escaped key and generation", build: gcsStoreOnPrefix("tenant"),
			req:  manifestreader.GetRequest{Key: "a b/c?d.yaml", ETag: "5", VersionID: "9", Limit: 10},
			head: map[string]string{hdrGeneration: "9"},
			want: seen{
				path:  "/storage/v1/b/control/o/tenant%2Fa%20b%2Fc%3Fd.yaml",
				query: "alt=media&generation=9&ifGenerationNotMatch=5&prettyPrint=false&projection=full",
			},
		},
		{
			name: "azure prefix, escaped key and version", build: azStoreOnPrefix("tenant"),
			req:  manifestreader.GetRequest{Key: "a b/c?d.yaml", ETag: `"0x5"`, VersionID: "v9", Limit: 10},
			head: map[string]string{"ETag": `"0x9"`},
			want: seen{
				path:        "/devaccount/control/tenant/a%20b/c%3Fd.yaml",
				query:       "versionid=v9",
				ifNoneMatch: `"0x5"`,
				auth:        true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := make(chan seen, 1)
			_, err := tt.build(t, record(out, http.StatusOK, tt.head)).Get(context.Background(), tt.req)
			require.NoError(t, err)

			assert.Equal(t, tt.want, <-out)
		})
	}
}

func gcsStoreOnPrefix(prefix string) func(*testing.T, http.Handler) manifestreader.ObjectStore {
	return func(t *testing.T, handler http.Handler) manifestreader.ObjectStore {
		t.Helper()

		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)

		store, err := manifestreader.NewGCSStore(t.Context(), &manifestreader.GCSStoreConfig{
			Bucket: gcsBucket, Prefix: prefix, Endpoint: srv.URL + "/storage/v1/",
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })

		return store
	}
}

func azStoreOnPrefix(prefix string) func(*testing.T, http.Handler) manifestreader.ObjectStore {
	return func(t *testing.T, handler http.Handler) manifestreader.ObjectStore {
		t.Helper()

		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)

		store, err := manifestreader.NewAzureBlobStore(&manifestreader.AzureBlobStoreConfig{
			AccountName: azAccount, Container: azContainer, Prefix: prefix, Endpoint: srv.URL + "/" + azAccount,
			AccountKey: manifestreader.NewSecret(azKey()),
		})
		require.NoError(t, err)
		t.Cleanup(store.CloseIdleConnections)

		return store
	}
}

// TestCloudStore_NoAnswer: a connection that is cut before any answer is a failure that may pass, and the cause
// names no address.
func TestCloudStore_NoAnswer(t *testing.T) {
	t.Parallel()

	cut := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}

		conn, _, err := hijacker.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	})

	tests := []struct {
		build func(t *testing.T, handler http.Handler) manifestreader.ObjectStore
		name  string
	}{{name: nameGCS, build: gcsStoreOnPrefix("")}, {name: nameAzure, build: azStoreOnPrefix("")}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := tt.build(t, cut).Get(t.Context(), manifestreader.GetRequest{Key: keyYAML, Limit: 10})

			assertGet(t, &wantGet{reason: manifestreader.ReasonError, retryable: true}, obj, err)
			assert.NotContains(t, err.Error(), "127.0.0.1")
		})
	}
}
