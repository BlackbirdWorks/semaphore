package connection_test

import (
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	bagTenant   = "tenant"
	bagValue    = "acme"
	secretKeyID = "AKIDTEST"
	spanS3Get   = "S3.GetObject"
)

// newTracing returns the providers of the relay on an in-memory exporter.
func newTracing(t *testing.T) (tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return tracing.New(provider, nil, nil), sink
}

// baggageContext returns a context that carries a baggage entry.
func baggageContext(t *testing.T) context.Context {
	t.Helper()

	member, err := baggage.NewMember(bagTenant, bagValue)
	require.NoError(t, err)

	bag, err := baggage.New(member)
	require.NoError(t, err)

	return baggage.ContextWithBaggage(t.Context(), bag)
}

// spansNamed returns the ended spans of that name, in the order they ended.
func spansNamed(sink *tracetest.SpanRecorder, name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == name {
			out = append(out, span)
		}
	}

	return out
}

// countNamed counts the ended spans of that name.
func countNamed(sink *tracetest.SpanRecorder, name string) int {
	count := 0

	for _, span := range sink.Ended() {
		if span.Name() == name {
			count++
		}
	}

	return count
}

func attributesOf(span sdktrace.ReadOnlySpan) map[string]string {
	out := map[string]string{}

	for _, kv := range span.Attributes() {
		out[string(kv.Key)] = kv.Value.String()
	}

	return out
}

func TestWithTracing_S3(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantStatusCode string
		steps          []step
		wantRequests   int
		wantRetries    int
		wantStatus     codes.Code
	}{
		{
			name: "ok", steps: []step{{status: 200, body: valueHello}}, wantStatusCode: "200", wantRequests: 1,
			wantRetries: 1, wantStatus: codes.Ok,
		},
		{
			name: "an API error", steps: []step{{status: 404, body: noSuchKeyXML}}, wantStatus: codes.Error,
			wantStatusCode: "404", wantRequests: 1, wantRetries: 1,
		},
		{
			name:  "a retried operation is one span",
			steps: []step{{status: 503, body: slowDownXML}, {status: 200, body: valueHello}}, wantStatusCode: "200",
			wantRequests: 2, wantRetries: 2, wantStatus: codes.Ok,
		},
		{
			name:       "a transport failure",
			steps:      []step{{err: io.ErrUnexpectedEOF}, {err: io.ErrUnexpectedEOF}, {err: io.ErrUnexpectedEOF}},
			wantStatus: codes.Error, wantStatusCode: "0", wantRequests: 3, wantRetries: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink := newTracing(t)
			ctx, parent := providers.Tracer().
				Start(baggageContext(t), "parent", trace.WithSpanKind(trace.SpanKindInternal))
			transport := newScripted(tt.steps...)
			rec := &recorder{}
			fac := connection.New(
				connection.WithRoundTripper(transport), connection.WithObserver(rec), connection.WithTracing(providers))
			require.NoError(t, fac.Set(connC, testS3()))

			client, err := fac.S3(ctx, connC)
			require.NoError(t, err)

			in := &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("flags/a.yaml")}
			_, err = client.GetObject(ctx, in)

			parent.End()

			require.Equal(t, 1, countNamed(sink, spanS3Get), "a retried operation is one span")

			named := spansNamed(sink, spanS3Get)
			require.Len(t, named, 1)

			span := named[0]
			attrs := attributesOf(span)

			assert.Equal(t, spanS3Get, span.Name())
			assert.Equal(t, trace.SpanKindClient, span.SpanKind())
			assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
			assert.Equal(t, parent.SpanContext().TraceID(), span.SpanContext().TraceID())
			assert.Equal(t, tt.wantStatus, span.Status().Code)
			assert.Equal(t, "S3", attrs["rpc.service"])
			assert.Equal(t, "GetObject", attrs["rpc.method"])
			assert.Equal(t, tt.wantRetries, countNamed(sink, "Attempt"), "each attempt is a child span")
			assert.Equal(t, 1, countNamed(sink, "RetryLoop"))

			calls := spansNamed(sink, "DoHTTPRequest")
			require.Len(t, calls, tt.wantRequests)
			assert.Equal(t, tt.wantStatusCode, attributesOf(calls[len(calls)-1])["http.status_code"], "the last call")
			assert.Equal(t, tt.wantRequests, transport.count())
			assert.Len(t, rec.all(), tt.wantRequests, "the observer counts every attempt")
			assertNotPropagated(t, transport)

			if tt.wantStatus == codes.Error {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assertNoSecret(t, sink, secretKeyID, secretKey())
		})
	}
}

// assertNotPropagated checks what the SDK does: it records spans but puts no trace context on its requests.
func assertNotPropagated(t *testing.T, transport *scriptedTransport) {
	t.Helper()

	transport.mu.Lock()
	defer transport.mu.Unlock()

	for _, req := range transport.requests {
		assert.Empty(t, req.Header.Get("Traceparent"))
		assert.Empty(t, req.Header.Get("Baggage"))
	}
}

// assertNoSecret fails when the name, an attribute, an event or the status of a recorded span holds one of the values.
func assertNoSecret(t *testing.T, sink *tracetest.SpanRecorder, values ...string) {
	t.Helper()

	var texts []string

	for _, span := range sink.Ended() {
		texts = append(texts, span.Name(), span.Status().Description)

		for _, kv := range span.Attributes() {
			texts = append(texts, string(kv.Key), kv.Value.String())
		}

		for _, event := range span.Events() {
			texts = append(texts, event.Name)

			for _, kv := range event.Attributes {
				texts = append(texts, kv.Value.String())
			}
		}
	}

	for _, text := range texts {
		for _, value := range values {
			assert.NotContains(t, text, value)
		}
	}
}

func TestWithTracing_Off(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := providers.Tracer().Start(baggageContext(t), "parent", trace.WithSpanKind(trace.SpanKindInternal))
	_ = providers
	transport := newScripted(step{status: 200, body: valueHello})
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithTracing(tracing.Providers{}))
	require.NoError(t, fac.Set(connC, testS3()))

	client, err := fac.S3(ctx, connC)
	require.NoError(t, err)

	_, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("k")})
	require.NoError(t, err)
	parent.End()

	assert.Len(t, sink.Ended(), 1, "nothing but the parent")
	require.Equal(t, 1, transport.count())
	assert.Empty(t, transport.requests[0].Header.Get("Traceparent"))
	assert.Empty(t, transport.requests[0].Header.Get("Baggage"))
}

func TestWithTracing_SQS(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := providers.Tracer().Start(baggageContext(t), "parent", trace.WithSpanKind(trace.SpanKindInternal))
	transport := newScripted(step{
		status: 200, body: `{"Messages":[]}`, header: http.Header{headerType: {"application/x-amz-json-1.0"}},
	})
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithTracing(providers))
	require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))

	client, err := fac.SQS(ctx, "queue")
	require.NoError(t, err)

	queueURL := "https://sqs.us-east-1.amazonaws.com/123456789012/flags-events"
	_, err = client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(queueURL)})
	require.NoError(t, err)
	parent.End()

	named := spansNamed(sink, "SQS.ReceiveMessage")
	require.Len(t, named, 1)

	span := named[0]
	assert.Equal(t, trace.SpanKindClient, span.SpanKind())
	assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
	assert.Equal(t, "SQS", attributesOf(span)["rpc.service"])
	assertNotPropagated(t, transport)
	assertNoSecret(t, sink, secretKeyID, secretKey())
}

func TestWithTracing_HeadObject(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := providers.Tracer().Start(baggageContext(t), "parent", trace.WithSpanKind(trace.SpanKindInternal))
	rec := &recorder{}
	transport := newScripted(step{status: 200})
	fac := connection.New(
		connection.WithRoundTripper(transport), connection.WithObserver(rec), connection.WithTracing(providers))
	require.NoError(t, fac.Set(connC, testS3()))

	client, err := fac.S3(ctx, connC)
	require.NoError(t, err)

	_, err = client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
	require.NoError(t, err)
	parent.End()

	assert.Len(t, spansNamed(sink, "S3.HeadObject"), 1)
	assert.Equal(t, []observation{{connC, opHead, resOK}}, rec.all(), "a HEAD is still counted")
}

// secretKey returns the fake value that the tests use.
func secretKey() string {
	return testsecret.Decode("c2VjcmV0LXRlc3Q=")
}
