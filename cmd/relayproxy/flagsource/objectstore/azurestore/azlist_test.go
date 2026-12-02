package azurestore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

// azListerFixture is a store on the fake of the Blob service with the prefix of the connection (empty: none). Objects
// outside the prefix are in the container whatever the case does.
func azListerFixture(prefix string) storetest.ListerFactory {
	return func(t *testing.T) storetest.ListerFixture {
		t.Helper()

		backend := cloudfake.NewAzure(prefix)
		srv := httptest.NewServer(backend)

		store, err := azurestore.New(&azurestore.Config{
			AccountName: azAccount, Container: azContainer, Prefix: prefix, Endpoint: backend.Endpoint(srv.URL),
			AccountKey: storekit.NewSecret(azKey()),
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			store.CloseIdleConnections()
			srv.Close()
		})

		if prefix != "" {
			backend.PutOutside(prefix+"-sibling/sets/z.yaml", []byte("z"))
			backend.PutOutside("sets/outside.yaml", []byte("z"))
		}

		return storetest.ListerFixture{Store: store, Lister: store, Backend: backend}
	}
}

// The contract of a lister, on the fake of the Blob service: with no prefix on the connection and with one.
func TestConformance_FakeAzureLister(t *testing.T) {
	t.Parallel()

	storetest.RunLister(t, "fake azure", azListerFixture(""))
	storetest.RunLister(t, "fake azure with a prefix", azListerFixture("teams/a"))
}

const listXML = `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="control"><Blobs>` +
	`<Blob><Name>%s</Name><Properties><Last-Modified>Fri, 02 Jan 2026 03:04:05 GMT</Last-Modified>` +
	`<Etag>0x8D</Etag><Content-Length>3</Content-Length></Properties></Blob>` +
	`<Blob><Name>nil-properties</Name></Blob></Blobs><NextMarker>%s</NextMarker></EnumerationResults>`

func azStoreWith(t *testing.T, handler http.Handler, opts ...func(*azurestore.Config)) *azurestore.Store {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	cfg := &azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: storekit.NewSecret(azKey()),
	}
	for _, opt := range opts {
		opt(cfg)
	}

	store, err := azurestore.New(cfg)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return store
}

func answer(status int, code, body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.Header().Set("X-Ms-Error-Code", code)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
}

func TestAzureStore_List(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		prefix     string
		body       string
		status     int
		token      string
		req        objectstore.ListRequest
		wantErr    error
		wantKeys   []string
		wantNext   string
		wantMarker string
	}{
		{
			name: "the keys are below the prefix of the connection and a blob without properties is left out", prefix: "teams/a",
			status: http.StatusOK, req: objectstore.ListRequest{Prefix: "sets/"},
			body:     strings.Replace(listXML, "%s", "teams/a/sets/x.yaml", 1),
			wantKeys: []string{"sets/x.yaml"}, wantMarker: "0x8D/3", wantNext: "next",
		},
		{
			name: "a token that comes back is a failed listing", status: http.StatusOK,
			req:     objectstore.ListRequest{Prefix: "sets/", Token: "next"},
			body:    strings.Replace(listXML, "%s", "sets/x.yaml", 1),
			wantErr: storekit.ErrListLoop,
		},
		{
			name: "a prefix with a control character is refused", status: http.StatusOK,
			req: objectstore.ListRequest{Prefix: "sets/\n"}, body: "", wantErr: storekit.ErrCloudKeyRefused,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := strings.Replace(tt.body, "%s", "next", 1)
			store := azStoreWith(t, answer(tt.status, "", body), func(c *azurestore.Config) { c.Prefix = tt.prefix })

			page, err := store.List(t.Context(), tt.req)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantNext, page.Next)
			require.Len(t, page.Entries, len(tt.wantKeys))
			assert.Equal(t, tt.wantKeys[0], page.Entries[0].Key)
			assert.Equal(t, tt.wantMarker, page.Entries[0].Marker)
			assert.Equal(t, int64(1767323045), page.Entries[0].Modified.Unix())
		})
	}
}

// The failures of a listing and of a properties request are the classes of a read.
func TestAzureStore_ListAndHead_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		status        int
		code          string
		wantReason    string
		wantErr       error
		wantRetryable bool
	}{
		{name: "unavailable", status: http.StatusServiceUnavailable, code: "ServerBusy", wantReason: objectstore.ReasonError, wantRetryable: true},
		{name: "denied", status: http.StatusForbidden, code: "AuthorizationFailure", wantReason: objectstore.ReasonDenied},
		{name: "no container", status: http.StatusNotFound, code: "ContainerNotFound", wantErr: storekit.ErrCloudNoContainer},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := azStoreWith(t, answer(tt.status, tt.code, "<Error><Code>"+tt.code+"</Code></Error>"))

			for name, call := range map[string]func() error{
				"list": func() error {
					_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "sets/"})

					return err
				},
				"head": func() error {
					_, err := store.Head(t.Context(), "sets/a.yaml")

					return err
				},
			} {
				err := call()
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr, name)

					continue
				}

				var fetchErr *objectstore.FetchError

				require.ErrorAs(t, err, &fetchErr, name)
				assert.Equal(t, tt.wantReason, fetchErr.Reason, name)
				assert.Equal(t, tt.wantRetryable, fetchErr.Retryable, name)
			}
		})
	}
}

func TestAzureStore_Head(t *testing.T) {
	t.Parallel()

	backend := cloudfake.NewAzure("p")
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	store := azStoreWith(t, backend, func(c *azurestore.Config) { c.Prefix = "p" })
	require.NoError(t, backend.Put("sets/a.yaml", []byte("abc")))

	assert.True(t, store.CanHead())

	entry, err := store.Head(t.Context(), "sets/a.yaml")
	require.NoError(t, err)
	assert.Equal(t, "sets/a.yaml", entry.Key)
	assert.Equal(t, int64(3), entry.Size)

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "sets/"})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	assert.Equal(t, page.Entries[0], entry, "head and listing describe a blob alike")

	_, err = store.Head(t.Context(), "sets/missing.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	_, err = store.Head(t.Context(), "sets/\n")
	require.ErrorIs(t, err, storekit.ErrCloudKeyRefused)
}

// A listing and a properties request are one client span each, with no secret in its attributes.
func TestAzureStore_List_Trace(t *testing.T) {
	t.Parallel()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	backend := cloudfake.NewAzure("")
	store := azStoreWith(t, backend, func(c *azurestore.Config) { c.Tracing = tracing.New(provider, nil, nil) })
	require.NoError(t, backend.Put("sets/a.yaml", []byte("abc")))

	_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "sets/"})
	require.NoError(t, err)

	_, err = store.Head(t.Context(), "sets/a.yaml")
	require.NoError(t, err)

	spans := exporter.GetSpans()
	require.Len(t, spans, 2, "one client span for one call")

	for _, span := range spans {
		for _, attr := range span.Attributes {
			assert.NotContains(t, attr.Value.Emit(), azKey())
			assert.NotContains(t, strings.ToLower(attr.Value.Emit()), "sharedkey")
		}
	}

}
