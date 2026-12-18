package connection_test

import (
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
)

const (
	connDynamo = "ddb"
	jsonAmz    = "application/x-amz-json-1.0"
)

func dynamoSpec() *connection.AWSSpec {
	return &connection.AWSSpec{Type: connection.KindDynamoDB, Common: testS3().Common}
}

func TestFactory_DynamoDB(t *testing.T) {
	t.Parallel()

	transport := newScripted(step{
		status: 200, body: `{"Items":[],"Count":0}`, header: http.Header{headerType: {jsonAmz}},
	})
	fac := connection.New(connection.WithRoundTripper(transport))
	require.NoError(t, fac.Set(connDynamo, dynamoSpec()))
	require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))

	t.Run("the same client for every caller, on the endpoint of the connection", func(t *testing.T) {
		t.Parallel()

		first, err := fac.DynamoDB(t.Context(), connDynamo)
		require.NoError(t, err)

		second, err := fac.DynamoDB(t.Context(), connDynamo)
		require.NoError(t, err)

		assert.Same(t, first, second)

		_, err = first.Scan(t.Context(), &dynamodb.ScanInput{TableName: aws.String("flags")})
		require.NoError(t, err)
		require.Equal(t, 1, transport.count())
		assert.Equal(t, testEndpoint, transport.requests[0].URL.Scheme+"://"+transport.requests[0].URL.Host)
	})

	t.Run("a connection of another kind", func(t *testing.T) {
		t.Parallel()

		_, err := fac.DynamoDB(t.Context(), "queue")
		require.ErrorIs(t, err, connection.ErrWrongKind)

		var kind *connection.KindError

		require.ErrorAs(t, err, &kind)
		assert.Equal(t, connection.KindDynamoDB, kind.Want)
		assert.Equal(t, connection.KindSQS, kind.Got)
	})

	t.Run("an unknown connection", func(t *testing.T) {
		t.Parallel()

		_, err := fac.DynamoDB(t.Context(), "nope")
		require.ErrorIs(t, err, connection.ErrUnknownConnection)
	})

	t.Run("the kind is accepted by Kind and Validate", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, "dynamodb", dynamoSpec().Kind())
		require.NoError(t, dynamoSpec().Validate())
	})
}

func TestWithTracing_DynamoDB(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := providers.Tracer().Start(baggageContext(t), "parent", trace.WithSpanKind(trace.SpanKindInternal))
	transport := newScripted(step{
		status: 200, body: `{"Items":[],"Count":0}`, header: http.Header{headerType: {jsonAmz}},
	})
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithTracing(providers))
	require.NoError(t, fac.Set(connDynamo, dynamoSpec()))

	client, err := fac.DynamoDB(ctx, connDynamo)
	require.NoError(t, err)

	_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("flags")})
	require.NoError(t, err)
	parent.End()

	named := spansNamed(sink, "DynamoDB.Scan")
	require.Len(t, named, 1)

	span := named[0]
	assert.Equal(t, trace.SpanKindClient, span.SpanKind())
	assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
	assert.Equal(t, "DynamoDB", attributesOf(span)["rpc.service"])
	assertNotPropagated(t, transport)
	assertNoSecret(t, sink, secretKeyID, secretKey())
}
