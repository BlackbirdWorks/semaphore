package tracing_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var errBoom = errors.New("boom")

const (
	secretSig = "SECRETSIG"
	bagKey    = "tenant"
	bagVal    = "acme"
)

// recordingTransport is a transport that records the requests it receives and answers with the configured status.
type recordingTransport struct {
	err      error
	requests []*http.Request
	status   int
	mu       sync.Mutex
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.requests = append(r.requests, req)
	r.mu.Unlock()

	if r.err != nil {
		return nil, r.err
	}

	return &http.Response{
		StatusCode: r.status, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}, Request: req,
	}, nil
}

func newProviders(t *testing.T) (tracing.Providers, *tracetest.SpanRecorder, *sdkmetric.ManualReader) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	t.Cleanup(func() {
		assert.NoError(t, tracer.Shutdown(context.WithoutCancel(t.Context())))
		assert.NoError(t, meter.Shutdown(context.WithoutCancel(t.Context())))
	})

	return tracing.New(tracer, meter, nil), sink, reader
}

func TestProviders_Transport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		base         *recordingTransport
		name         string
		rawURL       string
		wantURL      string
		wantRespCode string
		wantStatus   codes.Code
	}{
		{
			name:         "a presigned URL: the query is not recorded",
			rawURL:       "https://bucket.s3.amazonaws.com/flags/a.yaml?X-Amz-Signature=" + secretSig,
			base:         &recordingTransport{status: 200},
			wantURL:      "https://bucket.s3.amazonaws.com/flags/a.yaml",
			wantRespCode: "200",
		},
		{
			name:   "the user info is not recorded",
			rawURL: "https://user:" + secretPassword() + "@example.test/hook/token",
			base: &recordingTransport{
				status: 500,
			},
			wantURL:      "https://example.test/hook/token",
			wantStatus:   codes.Error,
			wantRespCode: "500",
		},
		{
			name:   "a failure is an error status",
			rawURL: "https://example.test/x", base: &recordingTransport{err: errBoom},
			wantURL: "https://example.test/x", wantStatus: codes.Error,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink, _ := newProviders(t)

			member, err := baggage.NewMember(bagKey, bagVal)
			require.NoError(t, err)

			bag, err := baggage.New(member)
			require.NoError(t, err)

			ctx, parent := providers.TracerProvider.Tracer("test").Start(
				baggage.ContextWithBaggage(t.Context(), bag), "parent")

			client := &http.Client{Transport: providers.Transport(tt.base)}

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, tt.rawURL, http.NoBody)
			require.NoError(t, err)

			resp, err := client.Do(req)
			if resp != nil {
				require.NoError(t, resp.Body.Close())
			}

			parent.End()

			if tt.base.err != nil {
				require.ErrorIs(t, err, errBoom, "the error is the one of the transport, unchanged")
			} else {
				require.NoError(t, err)
			}

			// the transport under the instrumentation sees the real request
			require.Len(t, tt.base.requests, 1)
			assert.Equal(t, tt.rawURL, tt.base.requests[0].URL.String())
			assert.Contains(t, tt.base.requests[0].Header.Get("Traceparent"), parent.SpanContext().TraceID().String())
			assert.Equal(t, bagKey+"="+bagVal, tt.base.requests[0].Header.Get("Baggage"))

			ended := sink.Ended()
			clientIdx := clientSpanIndex(ended)

			require.GreaterOrEqual(t, clientIdx, 0)

			span := ended[clientIdx]
			assert.Equal(t, "GET", span.Name())
			assert.Equal(t, trace.SpanKindClient, span.SpanKind())
			assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
			assert.Equal(t, tt.wantStatus, span.Status().Code)
			assert.Contains(t, tt.base.requests[0].Header.Get("Traceparent"), span.SpanContext().SpanID().String())

			seen := attributesOf(span)

			assert.Equal(t, tt.wantURL, seen["url.full"])
			assert.Equal(t, tt.wantRespCode, seen["http.response.status_code"])

			// neither the credentials of the user info nor the query of the URL are ever recorded
			for _, text := range allText(span) {
				assert.NotContains(t, text, secretPassword())
				assert.NotContains(t, text, secretSig)
			}
		})
	}
}

// clientSpanIndex returns the index of the last ended span that is not the parent span, or -1.
func clientSpanIndex(ended []sdktrace.ReadOnlySpan) int {
	idx := -1

	for i, span := range ended {
		if span.Name() != "parent" {
			idx = i
		}
	}

	return idx
}

// attributesOf returns the attributes of the span as text.
func attributesOf(span sdktrace.ReadOnlySpan) map[string]string {
	seen := map[string]string{}

	for _, kv := range span.Attributes() {
		seen[string(kv.Key)] = kv.Value.String()
	}

	return seen
}

func allText(span sdktrace.ReadOnlySpan) []string {
	texts := []string{span.Name(), span.Status().Description}

	for _, kv := range span.Attributes() {
		texts = append(texts, string(kv.Key), kv.Value.String())
	}

	for _, event := range span.Events() {
		texts = append(texts, event.Name)

		for _, kv := range event.Attributes {
			texts = append(texts, kv.Value.String())
		}
	}

	return texts
}

func TestProviders_Transport_Off(t *testing.T) {
	t.Parallel()

	base := &recordingTransport{status: 200}

	tests := []struct {
		providers tracing.Providers
		name      string
	}{
		{name: "the zero value", providers: tracing.Providers{}},
		{name: "no tracer provider", providers: tracing.New(nil, nil, nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.False(t, tt.providers.Enabled())
			assert.Same(t, base, tt.providers.Transport(base), "the transport is not wrapped")
			assert.Nil(t, tt.providers.Transport(nil))
		})
	}
}

func TestProviders_Transport_Metrics(t *testing.T) {
	t.Parallel()

	providers, _, reader := newProviders(t)
	client := &http.Client{Transport: providers.Transport(&recordingTransport{status: 200})}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		"https://example.test/flags/a.yaml?X-Amz-Signature="+secretSig, http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	names := []string{}

	for _, scope := range data.ScopeMetrics {
		for _, metric := range scope.Metrics {
			names = append(names, metric.Name)

			hist, ok := metric.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}

			for _, point := range hist.DataPoints {
				for _, kv := range point.Attributes.ToSlice() {
					assert.NotContains(t, kv.Value.String(), secretSig)
					assert.NotContains(t, kv.Value.String(), "flags/a.yaml")
				}
			}
		}
	}

	assert.Contains(t, names, "http.client.request.duration")
}

func TestProviders_Start(t *testing.T) {
	t.Parallel()

	t.Run("off returns the context and a span that records nothing", func(t *testing.T) {
		t.Parallel()

		parent := tracenoop.Span{}
		ctx := trace.ContextWithSpan(t.Context(), parent)

		got, span := tracing.Providers{}.Start(ctx, "scope", "name", trace.SpanKindInternal)

		assert.Equal(t, ctx, got)
		assert.False(t, span.IsRecording())

		span.End()
	})

	t.Run("on starts a child of the span of the context", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)

		ctx, parent := providers.Start(t.Context(), "scope", "parent", trace.SpanKindServer)
		_, child := providers.Start(ctx, "scope", "child", trace.SpanKindInternal)

		child.End()
		parent.End()

		ended := sink.Ended()
		require.Len(t, ended, 2)
		assert.Equal(t, "child", ended[0].Name())
		assert.Equal(t, trace.SpanKindInternal, ended[0].SpanKind())
		assert.Equal(t, parent.SpanContext().SpanID(), ended[0].Parent().SpanID())
	})
}

func TestProviders_StartSpan(t *testing.T) {
	t.Parallel()

	t.Run("off starts spans that record nothing", func(t *testing.T) {
		t.Parallel()

		_, span := tracing.Providers{}.StartSpan(t.Context(), "name")
		defer span.End()

		assert.False(t, span.IsRecording())
	})

	t.Run("on starts spans in the provider, in the scope of the relay", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)

		_, span := providers.StartSpan(t.Context(), "name")
		span.End()

		ended := sink.Ended()
		require.Len(t, ended, 1)
		assert.Equal(t, "name", ended[0].Name())
		assert.Equal(t, trace.SpanKindInternal, ended[0].SpanKind())
		assert.Equal(t, tracing.ScopeName, ended[0].InstrumentationScope().Name)
	})
}

func TestProviders_Accessors(t *testing.T) {
	t.Parallel()

	off := tracing.Providers{}

	assert.False(t, off.Enabled())
	assert.Nil(t, off.TracerProvider)
	assert.Nil(t, off.Propagator)

	providers, _, _ := newProviders(t)
	assert.True(t, providers.Enabled())
	assert.Equal(t, []string{"baggage", "traceparent", "tracestate"}, sorted(providers.Propagator.Fields()))
	assert.False(t, tracing.New(nil, nil, nil).Enabled())
}

func sorted(in []string) []string {
	out := append([]string(nil), in...)

	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}

	return out
}

func TestProviders_HTTPClient(t *testing.T) {
	t.Parallel()

	t.Run("tracing off: the client of the seam, the transport as it is", func(t *testing.T) {
		t.Parallel()

		base := &recordingTransport{status: http.StatusOK}
		client := tracing.Providers{}.HTTPClient(2*time.Second, base)

		assert.Equal(t, 2*time.Second, client.Timeout)
		assert.Same(t, base, client.Transport)
	})

	t.Run("tracing on: a client span and the trace context on the request", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)
		base := &recordingTransport{status: http.StatusOK}
		client := providers.HTTPClient(0, base)

		assert.Equal(t, 10*time.Second, client.Timeout, "the default of the seam")

		ctx, parent := providers.TracerProvider.Tracer("test").Start(t.Context(), "parent")

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/x", http.NoBody)
		require.NoError(t, err)

		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		parent.End()

		require.Len(t, base.requests, 1)
		assert.Contains(t, base.requests[0].Header.Get("Traceparent"), parent.SpanContext().TraceID().String())
		assert.Len(t, sink.Ended(), 2)
	})
}

func TestSpan_Methods(t *testing.T) {
	t.Parallel()

	t.Run("a zero span does nothing and has no span context", func(t *testing.T) {
		t.Parallel()

		var span tracing.Span

		span.SetAttributes(attribute.String("k", "v"))
		span.SetStatus(codes.Error, "failed")
		span.RecordError(context.Canceled)
		span.End()

		assert.False(t, span.IsRecording())
		assert.False(t, span.SpanContext().IsValid())
	})

	t.Run("a started span records what it is given", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)

		_, span := providers.Start(t.Context(), "scope", "work", trace.SpanKindInternal)

		assert.True(t, span.IsRecording())
		assert.True(t, span.SpanContext().IsValid())

		span.SetAttributes(attribute.String("k", "v"))
		span.SetStatus(codes.Error, "failed")
		span.RecordError(context.Canceled)
		span.End()

		ended := sink.Ended()
		require.Len(t, ended, 1)
		require.Len(t, ended[0].Events(), 1)
		assert.Equal(t, "exception", ended[0].Events()[0].Name)
		assert.Equal(t, codes.Error, ended[0].Status().Code)
		assert.Equal(t, "failed", ended[0].Status().Description)
		assert.Equal(t, []attribute.KeyValue{attribute.String("k", "v")}, ended[0].Attributes())
	})
}

func secretPassword() string {
	return testsecret.Decode("aHVudGVyMg==")
}

func secretToken() string {
	return testsecret.Decode("QUtJQVRPS0VO")
}
