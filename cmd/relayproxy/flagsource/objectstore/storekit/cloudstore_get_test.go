package storekit_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

const (
	hdrRetryAfter = "Retry-After"
	hdrGeneration = "X-Goog-Generation"
	tagOne        = `"0x1"`
	jsonNoBucket  = `{"error":{"code":404,"message":"The specified bucket does not exist."}}`
	xmlCode       = "x-ms-error-code"
)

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

			storetest.Answer{Status: status, Headers: headers}.ServeHTTP(w, r)
		})
	}

	tests := []struct {
		name  string
		build func(t *testing.T, handler http.Handler) objectstore.ObjectStore
		req   objectstore.GetRequest
		head  map[string]string
		want  seen
	}{
		{
			name: "gcs prefix, escaped key and generation", build: gcsStoreOnPrefix("tenant"),
			req:  objectstore.GetRequest{Key: "a b/c?d.yaml", ETag: "5", VersionID: "9", Limit: 10},
			head: map[string]string{hdrGeneration: "9"},
			want: seen{
				path:  "/storage/v1/b/control/o/tenant%2Fa%20b%2Fc%3Fd.yaml",
				query: "alt=media&generation=9&ifGenerationNotMatch=5&prettyPrint=false&projection=full",
			},
		},
		{
			name: "azure prefix, escaped key and version", build: azStoreOnPrefix("tenant"),
			req:  objectstore.GetRequest{Key: "a b/c?d.yaml", ETag: `"0x5"`, VersionID: "v9", Limit: 10},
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

func gcsStoreOnPrefix(prefix string) func(*testing.T, http.Handler) objectstore.ObjectStore {
	return func(t *testing.T, handler http.Handler) objectstore.ObjectStore {
		t.Helper()

		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)

		store, err := gcsstore.New(t.Context(), &gcsstore.Config{
			Bucket: gcsBucket, Prefix: prefix, Endpoint: srv.URL + "/storage/v1/",
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })

		return store
	}
}

func azStoreOnPrefix(prefix string) func(*testing.T, http.Handler) objectstore.ObjectStore {
	return func(t *testing.T, handler http.Handler) objectstore.ObjectStore {
		t.Helper()

		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)

		store, err := azurestore.New(&azurestore.Config{
			AccountName: azAccount, Container: azContainer, Prefix: prefix, Endpoint: srv.URL + "/" + azAccount,
			AccountKey: storekit.NewSecret(azKey()),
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
		build func(t *testing.T, handler http.Handler) objectstore.ObjectStore
		name  string
	}{{name: nameGCS, build: gcsStoreOnPrefix("")}, {name: nameAzure, build: azStoreOnPrefix("")}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := tt.build(t, cut).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})

			storetest.AssertGet(t, &storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true}, obj, err)
			assert.NotContains(t, err.Error(), "127.0.0.1")
		})
	}
}
