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
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	bagTenant   = "tenant"
	bagValue    = "acme"
	secretKeyID = "AKIDTEST"
	secretKey   = "secret-test"
	spanS3Get   = "S3.GetObject"

	attrStatusCode = "http.response.status_code"
)

// newTracing returns the providers of the relay on an in-memory exporter.
func newTracing(t *testing.T) (tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return tracing.New(provider, nil, nil), sink
}

// tracedContext returns a context that carries a parent span and a baggage entry.
func tracedContext(t *testing.T, providers tracing.Providers) (context.Context, tracing.Span) {
	t.Helper()

	member, err := baggage.NewMember(bagTenant, bagValue)
	require.NoError(t, err)

	bag, err := baggage.New(member)
	require.NoError(t, err)

	ctx := baggage.ContextWithBaggage(t.Context(), bag)
	ctx, parent := providers.Start(ctx, "test", "parent", trace.SpanKindInternal)

	return ctx, parent
}

// clientSpans returns the ended spans that are not the parent.
func clientSpans(sink *tracetest.SpanRecorder) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() != "parent" {
			out = append(out, span)
		}
	}

	return out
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
		wantStatus     codes.Code
	}{
		{name: "ok", steps: []step{{status: 200, body: valueHello}}, wantStatusCode: "200", wantRequests: 1},
		{
			name: "an API error", steps: []step{{status: 404, body: noSuchKeyXML}}, wantStatus: codes.Error,
			wantStatusCode: "404", wantRequests: 1,
		},
		{
			name:  "a retried operation is one span",
			steps: []step{{status: 503, body: slowDownXML}, {status: 200, body: valueHello}}, wantStatusCode: "200",
			wantRequests: 2,
		},
		{
			name:       "a transport failure",
			steps:      []step{{err: io.ErrUnexpectedEOF}, {err: io.ErrUnexpectedEOF}, {err: io.ErrUnexpectedEOF}},
			wantStatus: codes.Error, wantStatusCode: "0", wantRequests: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink := newTracing(t)
			ctx, parent := tracedContext(t, providers)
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

			spans := clientSpans(sink)
			require.Len(t, spans, 1)

			span := spans[0]
			attrs := attributesOf(span)

			assert.Equal(t, spanS3Get, span.Name())
			assert.Equal(t, trace.SpanKindClient, span.SpanKind())
			assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
			assert.Equal(t, parent.SpanContext().TraceID(), span.SpanContext().TraceID())
			assert.Equal(t, tt.wantStatus, span.Status().Code)
			assert.Equal(t, tt.wantStatusCode, attrs[attrStatusCode])
			assert.Equal(t, "bucket", attrs["aws.s3.bucket"])
			assert.Equal(t, "flags/a.yaml", attrs["aws.s3.key"])
			assert.Equal(t, tt.wantRequests, transport.count())
			assert.Len(t, rec.all(), tt.wantRequests, "the observer counts every attempt")
			assertHeaders(t, transport, span)

			if tt.wantStatus == codes.Error {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assertNoSecret(t, span, secretKeyID, secretKey)
		})
	}
}

// assertHeaders checks that every request carries the trace context of the client span and the baggage of the context.
func assertHeaders(t *testing.T, transport *scriptedTransport, span sdktrace.ReadOnlySpan) {
	t.Helper()

	transport.mu.Lock()
	defer transport.mu.Unlock()

	for _, req := range transport.requests {
		assert.Contains(t, req.Header.Get("Traceparent"), span.SpanContext().TraceID().String())
		assert.Contains(t, req.Header.Get("Traceparent"), span.SpanContext().SpanID().String())
		assert.Equal(t, bagTenant+"="+bagValue, req.Header.Get("Baggage"))
	}
}

// assertNoSecret fails when an attribute, an event or the status holds one of the values.
func assertNoSecret(t *testing.T, span sdktrace.ReadOnlySpan, values ...string) {
	t.Helper()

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

	for _, text := range texts {
		for _, value := range values {
			assert.NotContains(t, text, value)
		}
	}
}

func TestWithTracing_Off(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := tracedContext(t, providers)
	_ = providers
	transport := newScripted(step{status: 200, body: valueHello})
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithTracing(tracing.Providers{}))
	require.NoError(t, fac.Set(connC, testS3()))

	client, err := fac.S3(ctx, connC)
	require.NoError(t, err)

	_, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("k")})
	require.NoError(t, err)
	parent.End()

	assert.Empty(t, clientSpans(sink))
	require.Equal(t, 1, transport.count())
	assert.Empty(t, transport.requests[0].Header.Get("Traceparent"))
	assert.Empty(t, transport.requests[0].Header.Get("Baggage"))
}

func TestWithTracing_SQS(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := tracedContext(t, providers)
	transport := newScripted(step{
		status: 200, body: `{"Messages":[]}`, header: http.Header{headerType: {"application/x-amz-json-1.0"}},
	})
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithTracing(providers))
	require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))

	cfg, err := fac.AWSConfig(ctx, "queue")
	require.NoError(t, err)

	queueURL := "https://sqs.us-east-1.amazonaws.com/123456789012/flags-events"
	_, err = sqs.NewFromConfig(cfg).ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(queueURL)})
	require.NoError(t, err)
	parent.End()

	spans := clientSpans(sink)
	require.Len(t, spans, 1)

	attrs := attributesOf(spans[0])
	assert.Equal(t, "SQS.ReceiveMessage", spans[0].Name())
	assert.Equal(t, queueURL, attrs["server.address"], "the stock instrumentation records the URL of the queue")
	assert.Equal(t, "aws_sqs", attrs["messaging.system"])
	assertHeaders(t, transport, spans[0])
	assertNoSecret(t, spans[0], secretKeyID, secretKey)
}

func TestWithTracing_HeadObject(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := tracedContext(t, providers)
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

	spans := clientSpans(sink)
	require.Len(t, spans, 1)
	assert.Equal(t, "S3.HeadObject", spans[0].Name())
	assert.Equal(t, []observation{{connC, opHead, resOK}}, rec.all(), "a HEAD is still counted")
	assert.Contains(t, attributesOf(spans[0]), string(attribute.Key("aws.s3.key")))
	assert.NotContains(t, spans[0].Name(), "/k")
}
