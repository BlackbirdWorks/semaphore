package gcsstore_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

func gcsStoreOn(t *testing.T, handler http.Handler) *gcsstore.Store {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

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
	cond := objectstore.GetRequest{Key: keyYAML, ETag: "7", Limit: 100}
	plain := objectstore.GetRequest{Key: keyYAML, Limit: 100}

	tests := []struct {
		name string
		resp storetest.Answer
		req  objectstore.GetRequest
		want storetest.WantGet
	}{
		{
			name: "ok",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: generation},
			req:  plain,
			want: storetest.WantGet{ETag: "7", Body: bodyABC},
		},
		{
			name: "304 for a condition",
			resp: storetest.Answer{Status: 304},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "304 without a condition", resp: storetest.Answer{Status: 304}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError},
		},
		{
			name: "an ETag that is no generation is no condition",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: generation},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				ETag:  "\"abc\"",
				Limit: 100,
			},
			want: storetest.WantGet{ETag: "7", Body: bodyABC},
		},
		{
			name: "200 with the held generation",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: generation},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "200 without a generation", resp: storetest.Answer{Status: 200, Body: bodyABC}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "404 for the object",
			resp: storetest.Answer{Status: 404, Body: `{"error":{"code":404,"message":"No such object: b/o"}}`},
			req:  plain,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "404 for the bucket",
			resp: storetest.Answer{
				Status:  404,
				Body:    jsonNoBucket,
				Headers: map[string]string{hdrContentType: "application/json"},
			},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "403",
			resp: storetest.Answer{Status: 403},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "401",
			resp: storetest.Answer{Status: 401},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "400",
			resp: storetest.Answer{Status: 400},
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
			name: "429 with a wait over the bound",
			resp: storetest.Answer{Status: 429, Headers: map[string]string{hdrRetryAfter: "99999"}},
			req:  plain,
			want: storetest.WantGet{
				Reason:     objectstore.ReasonError,
				Retryable:  true,
				Throttled:  true,
				RetryAfter: storekit.MaxCloudRetryAfter,
			},
		},
		{
			name: "429 with no wait", resp: storetest.Answer{Status: 429}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true, Throttled: true},
		},
		{
			name: "503 with a wait",
			resp: storetest.Answer{Status: 503, Headers: map[string]string{hdrRetryAfter: "5"}},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true, RetryAfter: 5 * time.Second},
		},
		{
			name: "500",
			resp: storetest.Answer{Status: 500},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "408",
			resp: storetest.Answer{Status: 408},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "body over the limit",
			resp: storetest.Answer{Status: 200, Body: strings.Repeat("x", 11), Headers: generation},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrTooLarge},
		},
		{
			name: "body at the limit",
			resp: storetest.Answer{Status: 200, Body: strings.Repeat("x", 10), Headers: generation},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: storetest.WantGet{ETag: "7", Body: strings.Repeat("x", 10)},
		},
		{
			name: "a version that is no generation",
			resp: storetest.Answer{Status: 200, Headers: generation},
			req: objectstore.GetRequest{
				Key:       keyYAML,
				VersionID: bodyABC,
				Limit:     10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "an unclean key",
			resp: storetest.Answer{Status: 200, Headers: generation},
			req: objectstore.GetRequest{
				Key:   "../m.yaml",
				Limit: 10,
			},
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := gcsStoreOn(t, tt.resp).Get(t.Context(), tt.req)
			storetest.AssertGet(t, &tt.want, obj, err)
		})
	}
}
