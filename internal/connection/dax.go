package connection

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/aws/aws-dax-go-v2/dax"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	reltracing "github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// ErrNoDAX is returned by [Factory.DAX] for a connection that names no DAX endpoint.
var ErrNoDAX = errors.New("connection: no DAX endpoint")

// daxScope is the instrumentation scope of the spans of the DAX client.
const daxScope = "semaphore/connection/dax"

// ErrDAXClosed is returned by a call of a [DAXClient] after Close: the library is never touched then (a call of the
// library after its Close panics). A caller classifies it as an unavailable cluster.
var ErrDAXClosed = errors.New("connection: DAX client closed")

// ErrDAXNotReady is returned by a call of a [DAXClient] whose cluster discovery has not ended before the context of the
// call did. The discovery runs in the background and never blocks the relay (see [Factory.DAX]): the calls that come
// after it ends work, with no restart.
var ErrDAXNotReady = errors.New("connection: DAX client is not ready")

// NotReadyError is the error of a call that stopped waiting for the build of the DAX client when its context ended. It
// matches [ErrDAXNotReady] and the context error, and says so with [NotReadyError.NotReady], so that a caller that
// must not import this package (the segment provider) can tell a client that is still being built from a cluster that
// failed.
type NotReadyError struct {
	cause error
}

// Error implements error.
func (e *NotReadyError) Error() string { return ErrDAXNotReady.Error() + ": " + e.cause.Error() }

// Unwrap returns [ErrDAXNotReady] and the context error.
func (e *NotReadyError) Unwrap() []error { return []error{ErrDAXNotReady, e.cause} }

// NotReady is always true: the client has no answer yet because it is not built.
func (*NotReadyError) NotReady() bool { return true }

// DAXActions are the IAM actions of the DAX data plane that the relay can send through a [DAXClient]: the member
// lookups and the start-up check are BatchGetItem requests. The relay never sends GetItem, Query or Scan to the
// cluster (the Query method of the client only satisfies the port of the segment provider, which uses the plain
// client for it). The user guide lists these actions, and a test compares the page with this list.
func DAXActions() []string { return []string{"dax:BatchGetItem"} }

// DAXClient is the client of a DAX cluster: the reads the relay makes through the cluster, each recorded as an
// OpenTelemetry client span. The DAX client takes no middleware, so the spans are made here: the same attributes as
// the spans of the DynamoDB client of the SDK (rpc.system, rpc.service, rpc.method) plus dax.accelerated=true. The
// protocol of DAX carries no trace context, so nothing is propagated to the cluster. The reads are made with the
// client of the library, which takes the types of the SDK.
//
// The library client is made in the background: the library asks the cluster for its members when it is built, which
// takes seconds for a cluster that does not answer (it then starts with no route and finds the members later, with its
// own refresh every few seconds). A call waits for it within its own context, and after Close every call returns
// [ErrDAXClosed] without touching the library; Close waits for the calls in flight (each carries the deadline of its
// lookup), so no call ever meets a closed library client. Close is safe to call again and from several goroutines.
type DAXClient struct {
	inner    *dax.Dax
	buildErr error
	ready    chan struct{}
	gone     chan struct{}
	tracing  reltracing.Providers
	mu       sync.RWMutex
	closed   bool
}

func newDAXClient(tracing reltracing.Providers) *DAXClient {
	return &DAXClient{ready: make(chan struct{}), gone: make(chan struct{}), tracing: tracing}
}

// Close stops the background refresh of the cluster members and closes the connections, after the calls in flight
// ended. After it every call returns [ErrDAXClosed].
func (c *DAXClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}

	c.closed = true
	close(c.gone)

	if c.inner == nil {
		return nil
	}

	err := c.inner.Close()
	if err != nil {
		return fmt.Errorf("connection: DAX close: %w", err)
	}

	return nil
}

// BatchGetItem reads through the cluster.
func (c *DAXClient) BatchGetItem(
	ctx context.Context, input *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	ctx, span := c.start(ctx, "BatchGetItem")
	defer span.End()

	err := c.waitReady(ctx)
	if err != nil {
		endSpan(span, err)

		return nil, wrapDAX("BatchGetItem", err)
	}

	// the read lock keeps Close from closing the library client under the call
	c.mu.RLock()
	defer c.mu.RUnlock()

	err = c.usable()
	if err != nil {
		endSpan(span, err)

		return nil, wrapDAX("BatchGetItem", err)
	}

	out, err := c.inner.BatchGetItem(ctx, input, opts...)
	endSpan(span, err)

	return out, wrapDAX("BatchGetItem", err)
}

// Query reads through the cluster.
func (c *DAXClient) Query(
	ctx context.Context, input *dynamodb.QueryInput, opts ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	ctx, span := c.start(ctx, "Query")
	defer span.End()

	err := c.waitReady(ctx)
	if err != nil {
		endSpan(span, err)

		return nil, wrapDAX("Query", err)
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	err = c.usable()
	if err != nil {
		endSpan(span, err)

		return nil, wrapDAX("Query", err)
	}

	out, err := c.inner.Query(ctx, input, opts...)
	endSpan(span, err)

	return out, wrapDAX("Query", err)
}

// attach gives the client the result of its build. A client that was closed meanwhile closes the library client at
// once.
func (c *DAXClient) attach(inner *dax.Dax, err error) {
	c.mu.Lock()
	closed := c.closed

	if !closed {
		c.inner, c.buildErr = inner, err
	}

	c.mu.Unlock()
	close(c.ready)

	if closed && inner != nil {
		_ = inner.Close()
	}
}

// waitReady waits for the build within ctx, and stops waiting when the client is closed.
func (c *DAXClient) waitReady(ctx context.Context) error {
	select {
	case <-c.ready:
		return nil
	case <-c.gone:
		return ErrDAXClosed
	case <-ctx.Done():
		select {
		case <-c.gone:
			return ErrDAXClosed // closed first: the post-close contract holds for a call that is cancelled too
		default:
		}

		return &NotReadyError{cause: ctx.Err()}
	}
}

// usable tells whether the library client may be called. The caller holds the read lock.
func (c *DAXClient) usable() error {
	switch {
	case c.closed:
		return ErrDAXClosed
	case c.buildErr != nil:
		return c.buildErr
	}

	return nil
}

func (c *DAXClient) start(ctx context.Context, method string) (context.Context, reltracing.Span) {
	ctx, span := c.tracing.Start(ctx, daxScope, "DynamoDB."+method, trace.SpanKindClient)
	span.SetAttributes(
		attribute.String("rpc.system", "aws-api"),
		attribute.String("rpc.service", "DynamoDB"),
		attribute.String("rpc.method", method),
		attribute.Bool("dax.accelerated", true),
	)

	return ctx, span
}

func endSpan(span reltracing.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "dax call failed")
	}
}

// DAX returns the DAX client of the dynamodb connection name: the same client for every caller until the identity of
// the connection changes, and [ErrNoDAX] when the connection has no daxEndpoint. It shares the credentials and the
// region of the DynamoDB client. It returns at once: the client is built in the background, outside the lock of the
// connection, so the DynamoDB client of the same connection (the flags) never waits for it. A cluster that does not
// answer leaves the client without routes; the library asks again every few seconds, so the lookups work as soon as the
// cluster answers, with no restart, and fail meanwhile as an unavailable cluster. The factory closes the client with
// its connection.
func (f *Factory) DAX(ctx context.Context, name string) (*DAXClient, error) {
	var (
		client  *DAXClient
		kindErr error
	)

	err := f.withEntry(ctx, name, false, func(ent *entry, cfg *aws.Config) {
		spec, isAWS := ent.spec.(*AWSSpec)

		switch {
		case ent.kind != KindDynamoDB || !isAWS:
			kindErr = &KindError{Name: name, Want: KindDynamoDB, Got: ent.kind}
		case spec.DAXEndpoint == "":
			kindErr = ErrNoDAX
		case ent.dax == nil:
			ent.dax = f.startDAX(ctx, cfg, spec)
		}

		client = ent.dax
	})
	if err != nil {
		return nil, err
	}

	if kindErr != nil {
		return nil, kindErr
	}

	return client, nil
}

// startDAX returns the client of the cluster and starts its build in the background.
//
// The library retries a read ReadRetries times; the DynamoDB client makes retry.maxAttempts attempts (the SDK default
// of 3 when it is not set), so the cluster gets the same number of retries: one less than the attempts. The retries
// share the deadline of the call (a lookup carries lookupTimeout): the library gives up with the context, and a
// retry never starts after it.
func (f *Factory) startDAX(ctx context.Context, cfg *aws.Config, spec *AWSSpec) *DAXClient {
	conf := dax.NewConfig(*cfg, spec.DAXEndpoint)
	conf.WriteRetries = 0 // the relay only reads
	conf.ReadRetries = max(cmp.Or(spec.Retry.MaxAttempts, retry.DefaultMaxAttempts)-1, 0)

	client := newDAXClient(f.tracing)

	background := context.WithoutCancel(ctx)

	go func() {
		var inner *dax.Dax

		var err error

		// a panic of the library is a failed build, so the calls that wait are told
		panicErr := panicguard.Call(background, "DAX client build", func() { inner, err = dax.New(conf) })
		if panicErr != nil {
			err = panicErr
		}

		if err != nil {
			err = fmt.Errorf("connection: DAX client: %w", err)
		}

		client.attach(inner, err)
	}()

	return client
}

// wrapDAX names the operation in the error of the library and keeps the error for [errors.As].
func wrapDAX(method string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("DAX %s: %w", method, err)
}
