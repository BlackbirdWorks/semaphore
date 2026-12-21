package gcsstore_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// listPrefix is the prefix the tests list below.
const listPrefix = "sets/"

// prefixedBackend writes below the prefix of the connection, as a publisher of the bucket does.
type prefixedBackend struct {
	*fakeGCSBackend

	prefix string
}

// listHandler answers the objects.list request with the pages it is given, and counts the requests.
type listHandler struct {
	pages map[string]string
	query []string
	count atomic.Int64
}

func (b prefixedBackend) Put(key string, content []byte) error {
	return b.fakeGCSBackend.Put(b.prefix+key, content)
}

func (b prefixedBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b prefixedBackend) Delete(key string) error { return b.fakeGCSBackend.Delete(b.prefix + key) }

// fakeListerFixture is a store on fake-gcs-server with the prefix of the connection (empty: none). A placeholder of a
// folder and an object of a sibling folder are in the bucket whatever the case does.
func fakeListerFixture(prefix string) storetest.ListerFactory {
	return func(t *testing.T) storetest.ListerFixture {
		t.Helper()

		server, err := fakestorage.NewServerWithOptions(
			fakestorage.Options{Scheme: "http", Host: "127.0.0.1", NoListener: false},
		)
		require.NoError(t, err)
		t.Cleanup(server.Stop)

		server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsBucket})

		store, err := gcsstore.New(t.Context(), &gcsstore.Config{
			Bucket: gcsBucket, Prefix: prefix, Endpoint: server.URL() + "/storage/v1/",
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

		backend := &fakeGCSBackend{server: server}
		if prefix != "" {
			// what is outside the prefix of the connection is never listed
			require.NoError(t, backend.Put(prefix+"-sibling/sets/z.yaml", []byte("z")))
			require.NoError(t, backend.Put("sets/outside.yaml", []byte("z")))
		}

		fix := storetest.ListerFixture{Store: store, Lister: store, Backend: backend}
		if prefix != "" {
			fix.Backend = prefixedBackend{fakeGCSBackend: backend, prefix: prefix + "/"}
		}

		return fix
	}
}

// The contract of a lister, on fake-gcs-server: with no prefix on the connection and with one.
func TestConformance_FakeGCSServerLister(t *testing.T) {
	t.Parallel()

	storetest.RunLister(t, "fake-gcs-server", fakeListerFixture(""))
	storetest.RunLister(t, "fake-gcs-server with a prefix", fakeListerFixture("teams/a"))
}

func (h *listHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.count.Add(1)

	h.query = append(h.query, r.URL.RawQuery)

	w.Header().Set(hdrContentType, "application/json")

	page, ok := h.pages[r.URL.Query().Get("pageToken")]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(jsonNoBucket))

		return
	}

	//nolint:errcheck // best-effort write in test handler or fake
	_, _ = w.Write([]byte(page))
}

func item(name string, generation, size int) string {
	return fmt.Sprintf(`{"name":%q,"generation":"%d","size":"%d","updated":"2026-01-02T03:04:05.678Z"}`,
		name, generation, size)
}

func TestGCSStore_List(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		pages      map[string]string
		name       string
		prefix     string
		wantNext   string
		wantMarker string
		req        objectstore.ListRequest
		wantKeys   []string
	}{
		{
			name:   "the keys are below the prefix of the connection, a folder placeholder is left out",
			prefix: "teams/a",
			req:    objectstore.ListRequest{Prefix: listPrefix},
			pages: map[string]string{
				"": `{"items":[` + item("teams/a/sets/", 1, 0) + `,` + item("teams/a/sets/x.yaml", 7, 3) + `]}`,
			},
			wantKeys:   []string{"sets/x.yaml"},
			wantMarker: "7",
		},
		{
			// the stored size of an object with Content-Encoding gzip is not the length of the body that a read returns
			name:       "the marker is the generation, whatever the stored size",
			req:        objectstore.ListRequest{Prefix: listPrefix},
			pages:      map[string]string{"": `{"items":[` + item("sets/z.yaml", 7, 1234) + `]}`},
			wantKeys:   []string{"sets/z.yaml"},
			wantMarker: "7",
		},
		{
			name:     "a token goes on to the next page",
			req:      objectstore.ListRequest{Prefix: listPrefix, Limit: 1},
			pages:    map[string]string{"": `{"items":[` + item("sets/a.yaml", 1, 1) + `],"nextPageToken":"t1"}`},
			wantKeys: []string{"sets/a.yaml"}, wantNext: "t1", wantMarker: "1",
		},
		{
			name:    "a token that comes back is a failed listing",
			req:     objectstore.ListRequest{Prefix: listPrefix, Token: "t1"},
			pages:   map[string]string{"t1": `{"items":[` + item("sets/a.yaml", 1, 1) + `],"nextPageToken":"t1"}`},
			wantErr: storekit.ErrListLoop,
		},
		{
			name:    "a missing bucket is a configuration failure",
			req:     objectstore.ListRequest{Prefix: listPrefix},
			pages:   map[string]string{"other": ""},
			wantErr: storekit.ErrCloudNoContainer,
		},
		{
			name:    "a prefix with a control character is refused",
			req:     objectstore.ListRequest{Prefix: "sets/\n"},
			pages:   map[string]string{"": "{}"},
			wantErr: storekit.ErrCloudKeyRefused,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := &listHandler{pages: tt.pages}
			srv := httptest.NewServer(handler)
			t.Cleanup(srv.Close)

			store, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: gcsBucket, Prefix: tt.prefix, Endpoint: srv.URL + "/storage/v1/",
			})
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = store.Close(context.Background()) })

			page, err := store.List(t.Context(), tt.req)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantNext, page.Next)

			keys := make([]string, 0, len(page.Entries))
			for _, entry := range page.Entries {
				keys = append(keys, entry.Key)
			}

			assert.Equal(t, tt.wantKeys, keys)
			assert.Equal(t, tt.wantMarker, page.Entries[0].Marker)
			assert.Equal(t, int64(1767323045), page.Entries[0].Modified.Unix(), "a whole second, as a read reports it")
			assert.Zero(t, page.Entries[0].Modified.Nanosecond())
		})
	}
}

// The failures of a listing are the classes of a read: throttling and server errors may pass, a refusal does not.
func TestGCSStore_List_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantReason    string
		status        int
		wantRetryable bool
		wantThrottled bool
	}{
		{
			name:          "throttled",
			status:        http.StatusTooManyRequests,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
			wantThrottled: true,
		},
		{
			name:          "unavailable",
			status:        http.StatusServiceUnavailable,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
		},
		{name: "denied", status: http.StatusForbidden, wantReason: objectstore.ReasonDenied},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := gcsStoreOn(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(hdrContentType, "application/json")
				w.WriteHeader(tt.status)
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(`{"error":{"code":` + strconv.Itoa(tt.status) + `,"message":"no"}}`))
			}))

			_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})

			var fetchErr *objectstore.FetchError

			require.ErrorAs(t, err, &fetchErr)
			assert.Equal(t, tt.wantReason, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
			assert.Equal(t, tt.wantThrottled, fetchErr.Throttled)
		})
	}
}

// A listing is one client span, with no secret in its attributes, and the store cannot describe one object.
func TestGCSStore_List_Trace(t *testing.T) {
	t.Parallel()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	handler := &listHandler{pages: map[string]string{"": `{"items":[` + item("sets/a.yaml", 1, 1) + `]}`}}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/",
		Tracing: tracing.New(provider, nil, nil),
	})
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.NoError(t, err)

	spans := exporter.GetSpans()
	require.Len(t, spans, 1, "one client span for one call")

	for _, attr := range spans[0].Attributes {
		assert.NotContains(t, strings.ToLower(attr.Value.String()), "bearer")
	}

	assert.False(t, store.CanHead())

	_, err = store.Head(t.Context(), "sets/a.yaml")
	require.ErrorIs(t, err, objectstore.ErrHeadUnsupported)
}
