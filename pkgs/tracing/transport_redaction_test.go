package tracing_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	cleanPath = "/clean"
	// closeFailureBound is how long a failing run waits for a connection that stayed open.
	closeFailureBound = 30 * time.Second
)

var errRefused = &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}

// seenRequest is what the server received.
type seenRequest struct {
	requestURI  string
	traceparent string
}

// recorder is a test server that records what it receives and redirects /clean to a signed URL.
type recorder struct {
	seen []seenRequest
	mu   sync.Mutex
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.seen = append(r.seen, seenRequest{requestURI: req.RequestURI, traceparent: req.Header.Get("Traceparent")})
	r.mu.Unlock()

	if req.URL.Path == cleanPath {
		http.Redirect(
			w,
			req,
			"/bucket/object?X-Amz-Signature="+secret()+"&X-Amz-Credential="+secret(),
			http.StatusFound,
		)

		return
	}

	w.WriteHeader(http.StatusOK)
}

// refusingTransport fails every dial: the client of a real transport gets a refused connection, without a port that
// another process could take.
func refusingTransport() *http.Transport {
	return &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return nil, errRefused
	}}
}

// urlErrorTransport returns a [url.Error] that quotes the URL with its query, as a transport that wraps a client does.
type urlErrorTransport struct{}

func (urlErrorTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return nil, &url.Error{Op: "Get", URL: req.URL.String(), Err: errBoom}
}

func TestProviders_Transport_NoSecretInSpans(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		path      string // path and query of the request
		userinfo  string
		wantQuery string   // the query the server must receive on its last hop
		wantHops  []string // the paths of the client spans
	}{
		{
			name: "an S3 pre-signed URL",
			path: "/bucket/object?X-Amz-Signature=" + testsecret.Decode("U0VDUkVU") + "&X-Amz-Credential=SECRET" +
				"&X-Amz-Security-Token=SECRET",
			wantHops:  []string{"/bucket/object"},
			wantQuery: "X-Amz-Signature=SECRET&X-Amz-Credential=SECRET&X-Amz-Security-Token=SECRET",
		},
		{
			name:      "an Azure SAS",
			path:      "/container/blob?sv=2024&sig=" + testsecret.Decode("U0VDUkVU"),
			wantHops:  []string{"/container/blob"},
			wantQuery: "sv=2024&sig=" + testsecret.Decode("U0VDUkVU"),
		},
		{
			name: "a private token", path: "/api/v4/files?private_token=SECRET", wantHops: []string{"/api/v4/files"},
			wantQuery: "private_token=SECRET",
		},
		{
			name: "the user info", path: "/flags.yaml", userinfo: "user:SECRET", wantHops: []string{"/flags.yaml"},
		},
		{
			name: "a redirect from a clean URL to a signed URL", path: cleanPath,
			wantHops:  []string{cleanPath, "/bucket/object"},
			wantQuery: "X-Amz-Signature=SECRET&X-Amz-Credential=SECRET",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink, _ := newProviders(t)
			rec := &recorder{}
			server := httptest.NewServer(rec)
			t.Cleanup(server.Close)

			target, err := url.Parse(server.URL + tt.path)
			require.NoError(t, err)

			if tt.userinfo != "" {
				target.User = url.UserPassword("user", secret())
			}

			client := &http.Client{Transport: providers.Transport(server.Client().Transport)}

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target.String(), http.NoBody)
			require.NoError(t, err)

			resp, err := client.Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			// the real request is intact: the URL of the response, the query and the trace header the server got
			assert.Equal(t, tt.wantHops[len(tt.wantHops)-1], resp.Request.URL.Path)
			assert.Equal(t, tt.wantQuery, resp.Request.URL.RawQuery)

			rec.mu.Lock()
			defer rec.mu.Unlock()

			require.Len(t, rec.seen, len(tt.wantHops))

			for i, hop := range rec.seen {
				assert.Contains(t, hop.requestURI, tt.wantHops[i])
				assert.NotEmpty(t, hop.traceparent, "the trace context is propagated")
			}

			assert.Contains(t, rec.seen[len(rec.seen)-1].requestURI, tt.wantQuery)

			ended := sink.Ended()
			require.Len(t, ended, len(tt.wantHops), "one client span for each hop")

			for i, span := range ended {
				assert.Equal(t, server.URL+tt.wantHops[i], attributesOf(span)["url.full"])
				assert.Contains(t, rec.seen[i].traceparent, span.SpanContext().SpanID().String())

				for _, text := range allText(span) {
					assert.NotContains(t, text, secret())
				}
			}
		})
	}
}

func TestProviders_Transport_NoSecretInErrors(t *testing.T) {
	t.Parallel()

	signed := "https://bucket.example.test/object?X-Amz-Signature=" + secret() + "&sig=" + secret()

	tests := []struct {
		base    http.RoundTripper
		target  string
		wantErr error
		name    string
	}{
		{name: "a refused connection", base: refusingTransport(), target: signed, wantErr: errRefused},
		{
			name: "a transport that quotes the URL in its error", base: urlErrorTransport{}, target: signed,
			wantErr: errBoom,
		},
		{
			name: "the user info of the URL", base: urlErrorTransport{}, wantErr: errBoom,
			target: "https://user:" + secret() + "@bucket.example.test/object?private_token=" + secret(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink, reader := newProviders(t)
			client := &http.Client{Transport: providers.Transport(tt.base)}

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, tt.target, http.NoBody)
			require.NoError(t, err)

			resp, err := client.Do(req)
			require.Error(t, err)

			if resp != nil {
				require.NoError(t, resp.Body.Close())
				require.Fail(t, "a failed call has no response")
			}

			// the caller gets the error of the transport, with its chain
			var urlErr *url.Error

			require.ErrorAs(t, err, &urlErr)
			require.ErrorIs(t, err, tt.wantErr)

			ended := sink.Ended()
			require.Len(t, ended, 1)

			status := ended[0].Status()
			assert.Equal(t, "Error", status.Code.String())
			assert.NotEmpty(t, status.Description)

			for _, text := range allText(ended[0]) {
				assert.NotContains(t, text, secret())
			}

			for _, text := range metricText(t, reader) {
				assert.NotContains(t, text, secret())
			}
		})
	}
}

// metricText returns the names and the attribute values of every histogram point of the reader.
func metricText(t *testing.T, reader metric.Reader) []string {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	var texts []string

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			texts = append(texts, m.Name)

			hist, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}

			for _, point := range hist.DataPoints {
				for _, kv := range point.Attributes.ToSlice() {
					texts = append(texts, string(kv.Key), kv.Value.String())
				}
			}
		}
	}

	return texts
}

func TestProviders_Transport_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	states := make(chan http.ConnState, 8)

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) { states <- state }
	server.Start()
	t.Cleanup(server.Close)

	providers, _, _ := newProviders(t)
	client := &http.Client{Transport: providers.Transport(&http.Transport{})}

	req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, http.NoBody)
	require.NoError(t, reqErr)

	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	// the connection is idle: closing the idle connections of the client reaches the transport below the wrapper
	client.CloseIdleConnections()

	// a failing run ends at the bound; a passing one does not wait for it
	bound := time.After(closeFailureBound)

	for closed := false; !closed; {
		select {
		case state := <-states:
			closed = state == http.StateClosed
		case <-bound:
			require.FailNow(t, "the connection stayed open after CloseIdleConnections")
		}
	}

	// a base that is not an http.Transport is fine
	plain := &http.Client{Transport: providers.Transport(urlErrorTransport{})}
	assert.NotPanics(t, plain.CloseIdleConnections)
}

// A client whose URL path is a secret (WithSecretPath): the span has the scheme and the host and nothing else of the
// URL, no header content, and the status of a failed call is reduced the same way. The request that is sent is intact.
func TestProviders_Transport_SecretPath(t *testing.T) {
	t.Parallel()

	hookPath := "/services/" + secret() + "/token"

	t.Run("a call that works", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)
		rec := &recorder{}
		server := httptest.NewServer(rec)
		t.Cleanup(server.Close)

		client := &http.Client{Transport: providers.Transport(server.Client().Transport, tracing.WithSecretPath())}

		req, err := http.NewRequestWithContext(
			t.Context(), http.MethodPost, server.URL+hookPath+"?key="+secret(), http.NoBody)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+secret())

		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		rec.mu.Lock()
		require.Len(t, rec.seen, 1)
		assert.Equal(t, hookPath+"?key="+secret(), rec.seen[0].requestURI, "the server gets the real URL")
		assert.Empty(t, rec.seen[0].traceparent, "a third party gets no trace context")
		rec.mu.Unlock()

		ended := sink.Ended()
		require.Len(t, ended, 1, "the call has a span")

		var full string

		for _, kv := range ended[0].Attributes() {
			if string(kv.Key) == "url.full" {
				full = kv.Value.AsString()
			}
		}

		assert.Equal(t, server.URL, full)

		for _, text := range allText(ended[0]) {
			assert.NotContains(t, text, secret())
		}
	})

	t.Run("a call that fails", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)
		client := &http.Client{Transport: providers.Transport(urlErrorTransport{}, tracing.WithSecretPath())}

		req, err := http.NewRequestWithContext(
			t.Context(), http.MethodPost, "https://hooks.example.test"+hookPath+"?key="+secret(), http.NoBody)
		require.NoError(t, err)

		resp, err := client.Do(req)
		require.ErrorIs(t, err, errBoom)

		if resp != nil {
			require.NoError(t, resp.Body.Close())
		}

		ended := sink.Ended()
		require.Len(t, ended, 1)
		assert.Equal(t, "Error", ended[0].Status().Code.String())
		assert.Contains(t, ended[0].Status().Description, "https://hooks.example.test")

		for _, text := range allText(ended[0]) {
			assert.NotContains(t, text, secret())
		}
	})
}

// The normal transport sends the trace context and the baggage of the request context; the secret-path transport (a
// third party receives the request) sends none of them, and still records its span.
func TestProviders_Transport_PropagationHeaders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		opts        []tracing.TransportOption
		wantHeaders bool
	}{
		{name: "the normal transport", wantHeaders: true},
		{name: "the secret-path transport", opts: []tracing.TransportOption{tracing.WithSecretPath()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, tracer.Shutdown(context.WithoutCancel(t.Context()))) })

			providers := tracing.New(tracer, nil, propagation.NewCompositeTextMapPropagator(
				propagation.TraceContext{}, propagation.Baggage{}))

			headers := make(chan http.Header, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				headers <- r.Header.Clone()

				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			member, err := baggage.NewMember("tenant", "acme")
			require.NoError(t, err)

			bag, err := baggage.New(member)
			require.NoError(t, err)

			withBaggage := baggage.ContextWithBaggage(t.Context(), bag)

			ctx, span := providers.Tracer().Start(withBaggage, "request", trace.WithSpanKind(trace.SpanKindServer))

			defer span.End()

			client := &http.Client{Transport: providers.Transport(server.Client().Transport, tt.opts...)}

			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/hook", http.NoBody)
			require.NoError(t, err)

			resp, err := client.Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			got := <-headers

			for _, name := range []string{"Traceparent", "Baggage"} {
				assert.Equal(t, tt.wantHeaders, got.Get(name) != "", name)
			}

			var clients int

			for _, ended := range sink.Ended() {
				if ended.SpanKind() == trace.SpanKindClient {
					clients++
				}
			}

			assert.Equal(t, 1, clients, "the client span is recorded in both modes")
			assert.Empty(t, got.Values("Tracestate"))
		})
	}
}

func secret() string {
	return testsecret.Decode("U0VDUkVU")
}
