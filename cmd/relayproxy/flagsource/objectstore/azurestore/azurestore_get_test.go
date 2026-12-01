package azurestore_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

func azStoreOn(t *testing.T, handler http.Handler) *azurestore.Store {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: storekit.NewSecret(azKey()),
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

func TestAzureBlobStore_Get(t *testing.T) {
	t.Parallel()

	tag := map[string]string{"ETag": tagOne}
	cond := objectstore.GetRequest{Key: keyYAML, ETag: tagOne, Limit: 100}
	plain := objectstore.GetRequest{Key: keyYAML, Limit: 100}
	code := func(name string) map[string]string { return map[string]string{xmlCode: name} }

	tests := []struct {
		name string
		resp storetest.Answer
		req  objectstore.GetRequest
		want storetest.WantGet
	}{
		{
			name: "ok",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: tag},
			req:  plain,
			want: storetest.WantGet{ETag: tagOne, Body: bodyABC},
		},
		{
			name: "304 for a condition",
			resp: storetest.Answer{Status: 304},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "304 without a condition",
			resp: storetest.Answer{Status: 304},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError},
		},
		{
			name: "200 with the held ETag",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: tag},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "200 without an ETag", resp: storetest.Answer{Status: 200, Body: bodyABC}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "blob not found",
			resp: storetest.Answer{Status: 404, Headers: code("BlobNotFound")},
			req:  plain,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "container not found",
			resp: storetest.Answer{Status: 404, Headers: code("ContainerNotFound")},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "403",
			resp: storetest.Answer{Status: 403, Headers: code("AuthorizationFailure")},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "401",
			resp: storetest.Answer{Status: 401, Headers: code("AuthenticationFailed")},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "429 with a wait",
			resp: storetest.Answer{Status: 429, Headers: map[string]string{hdrRetryAfter: "12"}},
			req:  plain,
			want: storetest.WantGet{
				Reason:     objectstore.ReasonError,
				Retryable:  true,
				Throttled:  true,
				RetryAfter: 12 * time.Second,
			},
		},
		{
			name: "503 ServerBusy",
			resp: storetest.Answer{Status: 503, Headers: map[string]string{xmlCode: "ServerBusy", hdrRetryAfter: "30"}},
			req:  plain,
			want: storetest.WantGet{
				Reason:     objectstore.ReasonError,
				Retryable:  true,
				Throttled:  true,
				RetryAfter: 30 * time.Second,
			},
		},
		{
			name: "503 without a code",
			resp: storetest.Answer{Status: 503},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "500",
			resp: storetest.Answer{Status: 500},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "body over the limit",
			resp: storetest.Answer{Status: 200, Body: strings.Repeat("x", 11), Headers: tag},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrTooLarge},
		},
		{
			name: "an unknown version",
			resp: storetest.Answer{Status: 400, Headers: code("InvalidQueryParameterValue")},
			req: objectstore.GetRequest{
				Key:       keyYAML,
				VersionID: "nope",
				Limit:     10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "a 400 without a version",
			resp: storetest.Answer{Status: 400},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "an unclean key",
			resp: storetest.Answer{Status: 200, Headers: tag},
			req: objectstore.GetRequest{
				Key:   keyUnclean,
				Limit: 10,
			},
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := azStoreOn(t, tt.resp).Get(t.Context(), tt.req)
			storetest.AssertGet(t, &tt.want, obj, err)
		})
	}
}

// TestAzureBlobStore_GetModified: the time of the last change of the blob is the time of the object.
func TestAzureBlobStore_GetModified(t *testing.T) {
	t.Parallel()

	const lastModified = "Sat, 15 Mar 2025 10:30:00 GMT"

	handler := storetest.Answer{
		Status: http.StatusOK, Body: bodyABC, Headers: map[string]string{"ETag": tagOne, "Last-Modified": lastModified},
	}

	obj, err := azStoreOn(t, handler).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})
	require.NoError(t, err)

	assert.Equal(t, time.Date(2025, time.March, 15, 10, 30, 0, 0, time.UTC), obj.Modified.UTC())
}

// TestAzureBlobStore_NoAnswer: a connection that is cut before any answer is a failure that may pass, and the cause
// names no address.
func TestAzureBlobStore_NoAnswer(t *testing.T) {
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

	obj, err := azStoreOn(t, cut).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})

	storetest.AssertGet(t, &storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true}, obj, err)
	assert.NotContains(t, err.Error(), "127.0.0.1")
}
