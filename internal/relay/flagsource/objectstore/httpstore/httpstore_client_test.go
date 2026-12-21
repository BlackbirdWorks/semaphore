package httpstore_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const (
	keyMaxIdleConns = "maxIdleConns"
	keyKeepAlives   = "disableKeepAlives"
	keyIdleTimeout  = "idleConnTimeout"
	keyMaxConns     = "maxConnsPerHost"
)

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
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				DialContext:      nil,
				RoundTripper:     nil,
				Headers:          nil,
				Authorize:        nil,
				Reject:           nil,
				Now:              nil,
				ListingBody:      nil,
				Accept:           "",
				Query:            "",
				DirectoryMedia:   "",
				RemainingHeaders: nil,
				KeySuffix:        "",
				RateLimitPrefix:  "",
				CABundlePEM:      nil,
				ConnectTimeout:   0,
				HeaderTimeout:    0,
				RequestTimeout:   0,
				MaxRetryAfter:    0,
				MinTLSVersion:    0,
				AllowCleartext:   false,
				RateLimitHeaders: false,
				KeyAsSegment:     false,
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
		{name: "keep alives off", client: map[string]any{keyKeepAlives: true}, wantConns: 3},
		{
			name:      "pool section",
			client:    map[string]any{keyMaxIdleConns: 4, keyMaxConns: 2, keyIdleTimeout: "1m"},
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
	provider := trace.NewTracerProvider(trace.WithSpanProcessor(sink))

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

		_, err := w.Write([]byte("0123456789"))
		assert.NoError(t, err)
	}))

	store := storeOn(t, srv.URL, func(cfg *httpstore.Config) {
		cfg.Tracing = tracing.New(provider, nil, nil)
		cfg.Client = map[string]any{
			keyMaxIdleConns: 1, "maxIdleConnsPerHost": 1, keyMaxConns: 1, keyIdleTimeout: "1s",
			"expectContinueTimeout": "1s", keyKeepAlives: true, "forceAttemptHTTP2": true,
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

// A section does not lift the rule for cleartext: a non-loopback http address is refused at the construction exactly as
// without a section, and nothing is dialled (the address is a documentation one).
func TestNew_ClientSectionKeepsTheCleartextRule(t *testing.T) {
	t.Parallel()

	section := map[string]any{
		keyMaxIdleConns: 1, "maxIdleConnsPerHost": 1, keyMaxConns: 1, keyIdleTimeout: "1s",
		keyKeepAlives: true, "forceAttemptHTTP2": true, "readBufferSize": 4096, "writeBufferSize": 4096,
	}

	for name, client := range map[string]map[string]any{"no section": nil, "full section": section} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store, err := httpstore.New(&httpstore.Config{
				BaseURL: "http://203.0.113.9/flags", MaxRedirects: -1, Client: client,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				DialContext:      nil,
				RoundTripper:     nil,
				Headers:          nil,
				Authorize:        nil,
				Reject:           nil,
				Now:              nil,
				ListingBody:      nil,
				Accept:           "",
				Query:            "",
				DirectoryMedia:   "",
				RemainingHeaders: nil,
				KeySuffix:        "",
				RateLimitPrefix:  "",
				CABundlePEM:      nil,
				ConnectTimeout:   0,
				HeaderTimeout:    0,
				RequestTimeout:   0,
				MaxRetryAfter:    0,
				MinTLSVersion:    0,
				AllowCleartext:   false,
				RateLimitHeaders: false,
				KeyAsSegment:     false,
			})

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			require.NotErrorIs(t, err, optyaml.ErrSetting)
			assert.Nil(t, store)
		})
	}
}

// maxConnsPerHost: 1 with a server that holds the first request: the second request waits for the connection, ends at
// the request timeout with a retryable error, and the store serves again once the server answers.
func TestNew_ClientSectionOneConnectionStall(t *testing.T) {
	t.Parallel()

	var (
		calls   atomic.Int64
		started = make(chan struct{})
		release = make(chan struct{})
	)

	// the server holds every request until it is released: the held one times out first and frees the connection, and
	// the one that waited for it is held in turn and ends at its own timeout
	srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}

		select {
		case <-release:
			_, err := w.Write([]byte(helloBody))
			assert.NoError(t, err)
		case <-r.Context().Done():
		}
	}))

	store := storeOn(t, srv.URL, func(cfg *httpstore.Config) {
		cfg.Client = map[string]any{keyMaxConns: 1}
		cfg.RequestTimeout = 300 * time.Millisecond
	})

	first := make(chan error, 1)

	go func() {
		_, err := getHTTP(context.WithoutCancel(t.Context()), store, "a.yaml", "")
		first <- err
	}()

	<-started

	obj, err := getHTTP(t.Context(), store, "b.yaml", "")
	assertHTTP(t, &httpWant{fetchError: true, retryable: true, reason: objectstore.ReasonError}, &obj, err)

	require.Error(t, <-first, "the held request ends at its timeout too")
	close(release)

	obj, err = getHTTP(t.Context(), store, "c.yaml", "")
	assertHTTP(t, &httpWant{body: helloBody}, &obj, err)
}

// A RoundTripper in the config carries the requests of the store instead of its own transport (here the address is no
// real host), and the tracing wrapper stays around it: the request has the trace context and a client span.
func TestNew_RoundTripperIsTraced(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := trace.NewTracerProvider(trace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	network := memhttp.New()
	network.Handle("flags.test", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, err := w.Write([]byte("from memory"))
		assert.NoError(t, err)
	}))

	store := storeOn(t, "https://flags.test", func(cfg *httpstore.Config) {
		cfg.Tracing = tracing.New(provider, nil, nil)
		cfg.RoundTripper = network
	})

	got, err := getHTTP(t.Context(), store, "a.yaml", "")
	require.NoError(t, err)
	assert.Equal(t, "from memory", string(got.Bytes))

	require.Len(t, network.Requests(), 1)
	assert.NotEmpty(t, network.Requests()[0].Header.Get("Traceparent"), "the request carries the trace context")
	assert.NotEmpty(t, sink.Ended(), "a client span was recorded")
}
