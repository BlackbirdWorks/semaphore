package httpstore_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const keyMaxIdleConns = "maxIdleConns"

// A client section that the policy refuses stops the store at its construction, with the path of the key and no value.
func TestNew_ClientSectionRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  map[string]any
		name    string
		wantErr string
	}{
		{
			name:    "proxy",
			client:  map[string]any{"proxy": "http://p.example"},
			wantErr: "client.proxy: invalid client setting: refused",
		},
		{name: "tls", client: map[string]any{"tlsClientConfig": map[string]any{}}, wantErr: "refused: use tls"},
		{
			name:    "connect timeout",
			client:  map[string]any{"tlsHandshakeTimeout": "1s"},
			wantErr: "refused: use timeouts.connect",
		},
		{
			name:    "header timeout",
			client:  map[string]any{"responseHeaderTimeout": "1s"},
			wantErr: "refused: use timeouts.responseHeader",
		},
		{name: "range", client: map[string]any{keyMaxIdleConns: 99999}, wantErr: "expected an integer from 0 to 1024"},
		{
			name:    "unknown",
			client:  map[string]any{"nope": 1},
			wantErr: "client.nope: invalid client setting: unknown key",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := httpstore.New(&httpstore.Config{
				BaseURL: "https://flags.example.com", MaxRedirects: -1, Client: tt.client,
			})

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			require.ErrorIs(t, err, optyaml.ErrSetting)
			require.ErrorContains(t, err, tt.wantErr)
			assert.Nil(t, store)
		})
	}
}

// connections starts a server that counts the connections it accepts.
func connections(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()

	var count atomic.Int64

	srv := httptest.NewUnstartedServer(serveBody(helloBody))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			count.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	return srv, &count
}

// A key of the client section reaches the transport of the store: with disableKeepAlives every Get opens a connection,
// without it the connection is kept.
func TestNew_ClientSectionReachesTransport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client    map[string]any
		name      string
		wantConns int64
	}{
		{name: "default", wantConns: 1},
		{name: "keep alives off", client: map[string]any{"disableKeepAlives": true}, wantConns: 3},
		{
			name:      "pool section",
			client:    map[string]any{keyMaxIdleConns: 4, "maxConnsPerHost": 2, "idleConnTimeout": "1m"},
			wantConns: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, count := connections(t)
			store := storeOn(t, srv.URL, func(cfg *httpstore.Config) { cfg.Client = tt.client })

			for range 3 {
				_, err := getHTTP(t.Context(), store, "a.yaml", "")
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantConns, count.Load())
		})
	}
}

// Whatever the client section sets, the guards that wrap the transport stay: the request is traced, a redirect to
// another origin is refused, and the size limit of the body holds.
func TestNew_ClientSectionKeepsTheGuards(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	var elsewhereAsked atomic.Int64

	elsewhere := httptest.NewServer(
		http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhereAsked.Add(1) }),
	)
	t.Cleanup(elsewhere.Close)

	srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved.yaml" {
			http.Redirect(w, r, elsewhere.URL+"/x", http.StatusFound)

			return
		}

		_, _ = w.Write([]byte("0123456789"))
	}))

	store := storeOn(t, srv.URL, func(cfg *httpstore.Config) {
		cfg.Tracing = tracing.New(provider, nil, nil)
		cfg.Client = map[string]any{
			keyMaxIdleConns: 1, "maxIdleConnsPerHost": 1, "maxConnsPerHost": 1, "idleConnTimeout": "1s",
			"expectContinueTimeout": "1s", "disableKeepAlives": true, "forceAttemptHTTP2": true,
			"readBufferSize": 4096, "writeBufferSize": 4096,
		}
	})

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "big.yaml", Limit: 4})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	_, err = getHTTP(t.Context(), store, "moved.yaml", "")
	require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
	assert.Zero(t, elsewhereAsked.Load(), "the other origin was not asked")

	assert.NotEmpty(t, log.all()[0].header.Get("Traceparent"), "the transport is still traced")
	assert.NotEmpty(t, sink.Ended(), "a client span was recorded")
}
