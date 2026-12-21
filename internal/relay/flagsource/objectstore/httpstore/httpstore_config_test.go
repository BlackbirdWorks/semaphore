package httpstore_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	msgNotToken     = "not an HTTP token"
	msgSetByStore   = "is set by the store"
	msgTimeoutBound = "at most 10m0s"
)

// TestHTTPStore_BaseURLRules: https is required; cleartext http is accepted for a loopback host, or when the setting
// allows it; a URL with credentials, a query or a fragment is refused and the message never repeats the URL.
func TestHTTPStore_BaseURLRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		base      string
		allow     bool
		wantError bool
	}{
		{name: "https", base: "https://files.example.com/control"},
		{name: "https with a port and a trailing slash", base: "https://files.example.com:8443/a/b/"},
		{name: "http to 127.0.0.1", base: "http://127.0.0.1:8080/c"},
		{name: "http to another loopback address", base: "http://127.9.9.9/c"},
		{name: "http to the IPv6 loopback", base: "http://[::1]:8080/c"},
		{name: "http to localhost", base: "http://localhost:8080/c"},
		{name: "http to LOCALHOST", base: "http://LOCALHOST/c"},
		{name: "http to a host that is not loopback", base: "http://files.example.com/c", wantError: true},
		{name: "http to a private address", base: "http://10.0.0.5/c", wantError: true},
		{
			name:      "http to a name that only starts like localhost",
			base:      "http://localhost.example.com/c",
			wantError: true,
		},
		{name: "http to a host that is not loopback, allowed", base: "http://files.example.com/c", allow: true},
		{name: "credentials", base: "https://user:" + canaryURLSecret() + "@files.example.com/c", wantError: true},
		{name: "a user name only", base: "https://" + canaryURLSecret() + "@files.example.com/c", wantError: true},
		{name: "a query", base: "https://files.example.com/c?token=" + canaryURLSecret(), wantError: true},
		{name: "an empty query", base: "https://files.example.com/c?", wantError: true},
		{name: "a fragment", base: "https://files.example.com/c#" + canaryURLSecret(), wantError: true},
		{name: "an empty fragment", base: "https://files.example.com/c#", wantError: true},
		{name: "another scheme", base: "ftp://files.example.com/c", wantError: true},
		{name: "no scheme", base: "files.example.com/c", wantError: true},
		{name: "no host", base: "https:///c", wantError: true},
		{name: "an empty URL", base: "", wantError: true},
		{name: "not a URL", base: "https://[::1", wantError: true},
		{name: "an opaque URL", base: "https:files.example.com", wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := httpstore.New(&httpstore.Config{
				BaseURL: tt.base, AllowCleartext: tt.allow, MaxRedirects: -1,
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
				Client:           nil,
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
				RateLimitHeaders: false,
				KeyAsSegment:     false,
			})
			checkErr := storekit.ValidHTTPBaseURL(tt.base, tt.allow)

			if tt.wantError {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				require.ErrorIs(t, checkErr, objectstore.ErrInvalidConfig)
				assert.Nil(t, store)
				assert.NotContains(t, err.Error(), canaryURLSecret(), "the message never repeats the URL")

				return
			}

			require.NoError(t, err)
			require.NoError(t, checkErr)
			store.CloseIdleConnections()
		})
	}
}

func TestHTTPStore_HeaderRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		headers map[string]string
		name    string
		wantErr string
	}{
		{name: "none", headers: nil},
		{name: "an authorization header", headers: map[string]string{"Authorization": canaryHeaderSecret()}},
		{name: "a custom header, any case", headers: map[string]string{"x-api-token": "abc"}},
		{name: "a name that is not a token", headers: map[string]string{"Bad Name": "v"}, wantErr: msgNotToken},
		{name: "an empty name", headers: map[string]string{"": "v"}, wantErr: msgNotToken},
		{name: "a colon in the name", headers: map[string]string{"A:B": "v"}, wantErr: msgNotToken},
		{name: "Host", headers: map[string]string{"host": "evil.example"}, wantErr: "Host is set by the store"},
		{name: "If-None-Match", headers: map[string]string{"If-None-Match": "x"}, wantErr: msgSetByStore},
		{
			name:    "If-Modified-Since",
			headers: map[string]string{"if-modified-since": "x"},
			wantErr: msgSetByStore,
		},
		{
			name:    "Accept-Encoding",
			headers: map[string]string{"Accept-Encoding": "gzip"},
			wantErr: msgSetByStore,
		},
		{name: "Range", headers: map[string]string{"Range": "bytes=0-1"}, wantErr: msgSetByStore},
		{name: "Keep-Alive", headers: map[string]string{"Keep-Alive": "5"}, wantErr: msgSetByStore},
		{name: "Proxy-Connection", headers: map[string]string{"Proxy-Connection": "close"}, wantErr: msgSetByStore},
		{name: "Trailer", headers: map[string]string{"Trailer": "X"}, wantErr: msgSetByStore},
		{name: "Expect", headers: map[string]string{"Expect": "100-continue"}, wantErr: msgSetByStore},
		{
			name:    "a line break in the value",
			headers: map[string]string{"A": canaryHeaderSecret() + "\r\nX: y"},
			wantErr: "control character",
		},
		{
			name:    "a NUL in the value",
			headers: map[string]string{"A": canaryHeaderSecret() + "\x00"},
			wantErr: "control character",
		},
		{name: "an empty value", headers: map[string]string{"A": ""}, wantErr: "empty"},
		{
			name:    "the same header twice in two cases",
			headers: map[string]string{"X-Token": "a", "x-token": "b"}, wantErr: "is set twice",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := httpstore.New(&httpstore.Config{
				BaseURL: "https://files.example.com/c", Headers: tt.headers, MaxRedirects: -1,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				DialContext:      nil,
				RoundTripper:     nil,
				Authorize:        nil,
				Reject:           nil,
				Now:              nil,
				ListingBody:      nil,
				Client:           nil,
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

			if tt.wantErr == "" {
				require.NoError(t, err)
				store.CloseIdleConnections()

				return
			}

			require.ErrorIs(t, err, storekit.ErrHTTPHeader)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.NotContains(t, err.Error(), "header-CANARY", "the message never repeats a value")
		})
	}
}

func TestHTTPStore_OtherSettingRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mod     func(*httpstore.Config)
		name    string
		wantErr string
	}{
		{name: "the default redirects", mod: func(*httpstore.Config) {}},
		{
			name: "no redirects", mod: func(c *httpstore.Config) { c.MaxRedirects = 0 },
		},
		{
			name: "the most redirects",
			mod:  func(c *httpstore.Config) { c.MaxRedirects = storekit.MaxHTTPRedirects },
		},
		{
			name:    "more redirects than the bound",
			mod:     func(c *httpstore.Config) { c.MaxRedirects = storekit.MaxHTTPRedirects + 1 },
			wantErr: "at most 10 redirects",
		},
		{
			name: "the longest timeout",
			mod:  func(c *httpstore.Config) { c.RequestTimeout = storekit.MaxHTTPTimeout },
		},
		{
			name:    "a timeout above the bound",
			mod:     func(c *httpstore.Config) { c.RequestTimeout = storekit.MaxHTTPTimeout + 1 },
			wantErr: msgTimeoutBound,
		},
		{
			name:    "a negative connect timeout",
			mod:     func(c *httpstore.Config) { c.ConnectTimeout = -time.Second },
			wantErr: "not negative",
		},
		{
			name:    "a header timeout above the bound",
			mod:     func(c *httpstore.Config) { c.HeaderTimeout = 2 * storekit.MaxHTTPTimeout },
			wantErr: msgTimeoutBound,
		},
		{
			name:    "a Retry-After bound above the bound",
			mod:     func(c *httpstore.Config) { c.MaxRetryAfter = 2 * storekit.MaxHTTPTimeout },
			wantErr: msgTimeoutBound,
		},
		{
			name:    "a CA bundle that holds no certificate",
			mod:     func(c *httpstore.Config) { c.CABundlePEM = []byte("not a certificate") },
			wantErr: "holds no certificate",
		},
		{
			name: "a minimum below TLS 1.2 is raised to it",
			mod:  func(c *httpstore.Config) { c.MinTLSVersion = tls.VersionTLS10 },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &httpstore.Config{
				BaseURL:      "https://files.example.com/c",
				MaxRedirects: -1,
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
				Client:           nil,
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
			}
			tt.mod(cfg)

			store, err := httpstore.New(cfg)

			if tt.wantErr == "" {
				require.NoError(t, err)
				store.CloseIdleConnections()

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// TestHTTPStore_NeverPrintsAHeaderOrACredential: no formatting verb of the store shows a header value, and the
// address it shows is the one that was configured.
func TestHTTPStore_NeverPrintsAHeaderOrACredential(t *testing.T) {
	t.Parallel()

	store := storeOn(t, "https://files.example.com/control/", func(c *httpstore.Config) {
		c.Headers = map[string]string{"Authorization": canaryHeaderSecret()}
	})

	for _, verb := range []string{"%v", verbPlus, verbSharp, "%s", "%q", "%x"} {
		out := fmt.Sprintf(verb, store)

		assert.NotContains(t, out, "CANARY", verb)
	}

	assert.Equal(t, "HTTPStore{https://files.example.com/control}", fmt.Sprintf("%v", store))
	assert.Equal(t, "HTTPStore{https://files.example.com/control}", fmt.Sprintf(verbPlus, store))
	assert.NotContains(t, fmt.Sprintf(verbSharp, store), "Authorization")
}

// rawServer answers every connection with the bytes of reply and closes it. The listener is open from the start.
func rawServer(t *testing.T, reply string) string {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lis.Close()) })

	go func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			go func() {
				defer func() { assert.NoError(t, conn.Close()) }()

				buf := make([]byte, 4096)
				_, err2 := conn.Read(buf)
				assert.NoError(t, err2)

				_, err2 = conn.Write([]byte(reply))
				assert.NoError(t, err2)
			}()
		}
	}()

	return "http://" + lis.Addr().String()
}

// TestHTTPStore_BodyEnd: a body is complete only when the protocol says so. One that only the close of the connection
// delimits cannot be told from a cut one, and the flag set file has no checksum of its own, so it is refused.
func TestHTTPStore_BodyEnd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		reply string
		want  httpWant
	}{
		{
			name:  "delimited by the close of the connection (HTTP/1.1)",
			reply: "HTTP/1.1 200 OK\r\nConnection: close\r\nETag: \"v1\"\r\n\r\n{\"generation\": 1, \"obj",
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPUnboundedBody,
			},
		},
		{
			name:  "delimited by the close of the connection (HTTP/1.0)",
			reply: "HTTP/1.0 200 OK\r\n\r\n{\"generation\": 1, \"obj",
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPUnboundedBody,
			},
		},
		{
			name:  "chunked, cut before the last chunk",
			reply: "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
			want:  httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true},
		},
		{
			name:  "chunked, complete",
			reply: "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
			want:  httpWant{body: helloBody},
		},
		{
			name:  "announced length, complete",
			reply: "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
			want:  httpWant{body: helloBody},
		},
		{
			name:  "announced length, cut",
			reply: "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhello",
			want:  httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := storeOn(t, rawServer(t, tt.reply), nil)

			obj, err := getHTTP(t.Context(), store, "a", "")

			assertHTTP(t, &tt.want, &obj, err)
		})
	}
}

// TestHTTPStore_ConcurrentUse: one store serves many readers at once (run with -race).
func TestHTTPStore_ConcurrentUse(t *testing.T) {
	t.Parallel()

	srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"`+r.URL.Path+`"`)

		if r.Header.Get("If-None-Match") == `"`+r.URL.Path+`"` {
			w.WriteHeader(http.StatusNotModified)

			return
		}

		_, err := w.Write([]byte(r.URL.Path))
		assert.NoError(t, err)
	}))
	store := storeOn(t, srv.URL, nil)

	const workers = 16

	var wg sync.WaitGroup

	for i := range workers {
		wg.Go(func() {
			key := "k" + strconv.Itoa(i%4)

			for range 20 {
				obj, err := getHTTP(t.Context(), store, key, "")
				if assert.NoError(t, err) {
					assert.Equal(t, "/"+key, string(obj.Bytes))
				}

				_, err = getHTTP(t.Context(), store, key, obj.ETag)
				assert.ErrorIs(t, err, objectstore.ErrNotModified)
			}
		})
	}

	wg.Wait()
	assert.Equal(t, workers*20*2, log.count())
}

// TestHTTPStoreConfig_PrintsNoHeaderValue: the setting that holds the resolved secrets shows none in any format.
func TestHTTPStoreConfig_PrintsNoHeaderValue(t *testing.T) {
	t.Parallel()

	cfg := &httpstore.Config{
		BaseURL: "https://example.test", Headers: map[string]string{headerAuth: secretAuth()},
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		DialContext:      nil,
		RoundTripper:     nil,
		Authorize:        nil,
		Reject:           nil,
		Now:              nil,
		ListingBody:      nil,
		Client:           nil,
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
		MaxRedirects:     0,
		MinTLSVersion:    0,
		AllowCleartext:   false,
		RateLimitHeaders: false,
		KeyAsSegment:     false,
	}

	var logged bytes.Buffer

	slog.New(slog.NewJSONHandler(&logged, nil)).LogAttrs(t.Context(), slog.LevelInfo, "setting", slog.Any("cfg", cfg))

	encoded, err := json.Marshal(cfg.Headers, jsonkit.Wire())
	require.NoError(t, err)

	yamlHeaders, err := yaml.Marshal(cfg.Headers)
	require.NoError(t, err)

	for name, out := range map[string]string{
		"%v":      fmt.Sprintf("%v", cfg),
		verbPlus:  fmt.Sprintf(verbPlus, *cfg),
		verbSharp: fmt.Sprintf(verbSharp, *cfg),
		"%s":      fmt.Sprintf("%s", cfg.Headers),
		"json":    string(encoded),
		"yaml":    string(yamlHeaders),
		"slog":    logged.String(),
	} {
		assert.NotContains(t, out, "CANARY", name)
		assert.Contains(t, out, "redacted", name)
	}
}

// With tracing on, a read is a client span, a child of the span of the call, and the request carries the trace
// context and the baggage; no attribute holds the credentials of the headers or the key of the object.
func TestHTTPStore_Get_Tracing(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	srv, log := startHTTP(t, serveBody("flags: {}"))
	store := storeOn(t, srv.URL+"/control", func(cfg *httpstore.Config) {
		cfg.Tracing = tracing.New(provider, nil, nil)
		cfg.Headers = httpstore.HTTPHeaders{headerAuth: secretHeader()}
		cfg.AllowCleartext = true
	})

	member, err := baggage.NewMember("tenant", "acme")
	require.NoError(t, err)

	bag, err := baggage.New(member)
	require.NoError(t, err)

	ctx, parent := provider.Tracer("test").Start(baggage.ContextWithBaggage(t.Context(), bag), "parent")

	_, err = store.Get(ctx, objectstore.GetRequest{Key: "manifests/stable.yaml", Limit: httpLimit})
	require.NoError(t, err)
	parent.End()

	seen := log.all()
	require.Len(t, seen, 1)
	assert.Contains(t, seen[0].header.Get("Traceparent"), parent.SpanContext().TraceID().String())
	assert.Equal(t, "tenant=acme", seen[0].header.Get("Baggage"))
	assert.Equal(t, secretHeader(), seen[0].header.Get(headerAuth), "the request itself is not changed")

	var span sdktrace.ReadOnlySpan

	for _, ended := range sink.Ended() {
		if ended.Name() == "GET" {
			span = ended
		}
	}

	require.NotNil(t, span)
	assert.Equal(t, trace.SpanKindClient, span.SpanKind())
	assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())

	for _, kv := range span.Attributes() {
		assert.NotContains(t, kv.Value.String(), "very-secret-token")
	}

	assert.Equal(t, http.StatusOK, int(srvStatus(span)))
}

func srvStatus(span sdktrace.ReadOnlySpan) int64 {
	for _, kv := range span.Attributes() {
		if kv.Key == "http.response.status_code" {
			return kv.Value.AsInt64()
		}
	}

	return 0
}

func canaryURLSecret() string {
	return testsecret.Decode("dXJsLXBhc3MtQ0FOQVJZ")
}

func canaryHeaderSecret() string {
	return "Bearer " + testsecret.Decode("aGVhZGVyLUNBTkFSWQ==")
}

func secretHeader() string {
	return "Bearer " + testsecret.Decode("dmVyeS1zZWNyZXQtdG9rZW4=")
}
