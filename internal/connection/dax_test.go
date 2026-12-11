package connection_test

import (
	"net"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
)

// deadCluster is a listener that accepts a connection and closes it at once: the address of a cluster that does not
// answer the DAX protocol. The listener is open from the start of the test.
func deadCluster(t *testing.T) string {
	t.Helper()

	var lc net.ListenConfig

	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	done := make(chan struct{})

	t.Cleanup(func() {
		_ = lis.Close()

		<-done
	})

	go func() {
		defer close(done)

		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			_ = conn.Close()
		}
	}()

	return lis.Addr().String()
}

func daxSpec(endpoint string) *connection.AWSSpec {
	spec := dynamoSpec()
	spec.DAXEndpoint = endpoint

	return spec
}

func TestFactory_DAX(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("plain", dynamoSpec()))
	require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+deadCluster(t))))
	require.NoError(t, fac.Set("badscheme", daxSpec("ftp://h:1")))

	t.Run("a connection without daxEndpoint", func(t *testing.T) {
		t.Parallel()

		client, err := fac.DAX(t.Context(), "plain")

		require.ErrorIs(t, err, connection.ErrNoDAX)
		assert.Nil(t, client)
	})

	t.Run("a connection of another kind", func(t *testing.T) {
		t.Parallel()

		_, err := fac.DAX(t.Context(), "queue")

		require.ErrorIs(t, err, connection.ErrWrongKind)
	})

	t.Run("an unknown connection", func(t *testing.T) {
		t.Parallel()

		_, err := fac.DAX(t.Context(), "nobody")

		require.ErrorIs(t, err, connection.ErrUnknownConnection)
	})

	t.Run("an endpoint the client refuses", func(t *testing.T) {
		t.Parallel()

		client, err := fac.DAX(t.Context(), "badscheme")

		require.Error(t, err)
		assert.Nil(t, client)
	})

	t.Run("the same client for every caller", func(t *testing.T) {
		t.Parallel()

		first, err := fac.DAX(t.Context(), "accelerated")
		require.NoError(t, err)

		second, err := fac.DAX(t.Context(), "accelerated")
		require.NoError(t, err)

		assert.Same(t, first, second)
	})
}

func TestSpec_DAXEndpoint(t *testing.T) {
	t.Parallel()

	other := &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common, DAXEndpoint: "dax://h:1"}

	require.Error(t, other.Validate(), "daxEndpoint is for a dynamodb connection only")
	require.NoError(t, daxSpec("dax://h:1").Validate())
	assert.NotEqual(t, dynamoSpec().Identity(), daxSpec("dax://h:1").Identity(), "a new endpoint is a new client")
	assert.NotEqual(t, daxSpec("dax://h:1").Identity(), daxSpec("dax://h:2").Identity())
}

// A call through the cluster records one client span with the attributes of the DynamoDB spans and the mark of DAX; a
// failure of the cluster ends the span with an error status.
func TestDAXClient_Tracing(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	ctx, parent := tracedContext(t, providers)
	fac := connection.New(connection.WithTracing(providers))
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+deadCluster(t))))

	client, err := fac.DAX(ctx, "accelerated")
	require.NoError(t, err)

	key := map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "a"}}

	_, err = client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		"tbl": {Keys: []map[string]types.AttributeValue{key}},
	}})
	require.Error(t, err)

	_, err = client.Query(ctx, &dynamodb.QueryInput{TableName: aws.String("tbl")})
	require.Error(t, err)
	parent.End()

	for _, method := range []string{"BatchGetItem", "Query"} {
		named := spansNamed(sink, "DynamoDB."+method)
		require.Len(t, named, 1, method)

		span := named[0]
		attrs := attributesOf(span)

		assert.Equal(t, trace.SpanKindClient, span.SpanKind())
		assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
		assert.Equal(t, "aws-api", attrs["rpc.system"])
		assert.Equal(t, "DynamoDB", attrs["rpc.service"])
		assert.Equal(t, method, attrs["rpc.method"])
		assert.Equal(t, "true", attrs["dax.accelerated"])
		assert.Equal(t, codes.Error, span.Status().Code)
	}
}

func TestFactory_DAX_Closed(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+deadCluster(t))))

	_, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)

	// the reload that drops the connection closes the client with it
	require.NoError(t, fac.Replace(map[string]connection.Spec{}))

	_, err = fac.DAX(t.Context(), "accelerated")
	require.ErrorIs(t, err, connection.ErrUnknownConnection)
}
