package connection_test

import (
	"context"
	"errors"
	"net"
	"sync"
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
		//nolint:errcheck // best-effort cleanup in test teardown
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

			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	}()

	return lis.Addr().String()
}

// silentCluster is a listener that accepts connections and never answers: the library waits about five seconds for its
// cluster discovery against it.
func silentCluster(t *testing.T) string {
	t.Helper()

	var lc net.ListenConfig

	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	stop := make(chan struct{})
	done := make(chan struct{})

	t.Cleanup(func() {
		close(stop)

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = lis.Close()

		<-done
	})

	go func() {
		defer close(done)

		var held []net.Conn

		defer func() {
			for _, conn := range held {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = conn.Close()
			}
		}()

		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			held = append(held, conn)
		}
	}()

	return lis.Addr().String()
}

func batchInput() *dynamodb.BatchGetItemInput {
	key := map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "a"}}

	return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		"tbl": {Keys: []map[string]types.AttributeValue{key}},
	}}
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
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = fac.Replace(map[string]connection.Spec{}) }) // stops the background work of the clients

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

	t.Run("an endpoint the client refuses fails the calls, not the connection", func(t *testing.T) {
		t.Parallel()

		client, err := fac.DAX(t.Context(), "badscheme")
		require.NoError(t, err)

		_, err = client.BatchGetItem(t.Context(), batchInput())
		require.Error(t, err)
		assert.NotErrorIs(t, err, connection.ErrDAXClosed)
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
	ctx, parent := providers.Tracer().Start(baggageContext(t), "parent", trace.WithSpanKind(trace.SpanKindInternal))
	fac := connection.New(connection.WithTracing(providers))
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+deadCluster(t))))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = fac.Replace(map[string]connection.Spec{}) })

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
		assert.Equal(t, "1", attrs["dax.attempts"], "an error that is not Unknown is not retried")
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

// After Close every call returns the typed error and never reaches the library (a call of the library after its Close
// panics); Close can be called again.
func TestDAXClient_Close(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+deadCluster(t))))

	client, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)

	_, err = client.BatchGetItem(t.Context(), batchInput()) // the build ended: the call got past the wait for it
	require.Error(t, err)
	require.NotErrorIs(t, err, connection.ErrDAXClosed)

	require.NoError(t, client.Close())
	require.NoError(t, client.Close(), "a second Close does nothing")

	_, err = client.BatchGetItem(t.Context(), batchInput())
	require.ErrorIs(t, err, connection.ErrDAXClosed)

	_, err = client.Query(t.Context(), &dynamodb.QueryInput{TableName: aws.String("tbl")})
	require.ErrorIs(t, err, connection.ErrDAXClosed)
}

// Calls in flight while Close runs: each one ends with an answer or an error, none panics, and Close from two
// goroutines is safe (run under -race).
func TestDAXClient_CloseWithCallsInFlight(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+deadCluster(t))))

	client, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)

	const callers = 8

	var wg sync.WaitGroup

	failures := make([]error, callers)

	for i := range callers {
		wg.Go(func() {
			for range 20 {
				_, failures[i] = client.BatchGetItem(t.Context(), batchInput())
			}
		})
	}

	wg.Go(func() { assert.NoError(t, client.Close()) })
	wg.Go(func() { assert.NoError(t, client.Close()) })
	wg.Wait()

	for i := range failures {
		require.Error(t, failures[i], "no cluster answers: every call fails")
	}

	_, err = client.BatchGetItem(t.Context(), batchInput())
	require.ErrorIs(t, err, connection.ErrDAXClosed)
}

// The client is built in the background: Factory.DAX returns while the library still waits for a cluster that does not
// answer, the DynamoDB client of the same connection is not held back, and a call whose context ends first gets the
// typed not-ready error.
func TestFactory_DAX_DoesNotWaitForTheCluster(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+silentCluster(t))))

	client, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)

	_, err = fac.DynamoDB(t.Context(), "accelerated")
	require.NoError(t, err)

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	_, err = client.BatchGetItem(ended, batchInput())
	require.ErrorIs(t, err, connection.ErrDAXNotReady)
	require.ErrorIs(t, err, context.Canceled, "the context error is kept")

	// a caller that must not import this package tells a client that is still being built by its method
	pending, ok := errors.AsType[interface {
		error
		NotReady() bool
	}](err)
	require.True(t, ok)
	assert.True(t, pending.NotReady())

	require.NoError(t, client.Close(), "closing while the build runs")

	_, err = client.BatchGetItem(t.Context(), batchInput())
	require.ErrorIs(t, err, connection.ErrDAXClosed)
}

// A call with an ended context after Close gets the closed error, never the not-ready one, whichever case of the wait
// is picked (the build against a silent listener is still pending, so only Close and the context are ready).
func TestDAXClient_ClosedBeforeCancelled(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+silentCluster(t))))

	client, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)
	require.NoError(t, client.Close())

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	for range 50 {
		_, err = client.BatchGetItem(ended, batchInput())
		require.ErrorIs(t, err, connection.ErrDAXClosed)
	}
}

// A call whose context ended after the build finished is not "not ready": the client is built, so the error is the
// ordinary context error (the segment provider counts a not-ready call as no request and no outcome).
func TestDAXClient_BuiltBeforeTheContextEnded(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("accelerated", daxSpec("dax://"+deadCluster(t))))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = fac.Replace(map[string]connection.Spec{}) })

	client, err := fac.DAX(t.Context(), "accelerated")
	require.NoError(t, err)

	// the call waits for the build, then the library fails: the build is done when it returns
	_, err = client.BatchGetItem(t.Context(), batchInput())
	require.Error(t, err)

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	notReady := 0

	for range 200 {
		_, err = client.BatchGetItem(ended, batchInput())
		if errors.Is(err, connection.ErrDAXNotReady) {
			notReady++
		}
	}

	assert.Zero(t, notReady, "a finished build is never reported as pending")
}
