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
	"github.com/aws/smithy-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/retryread"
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

// DAXBackend is the part of the library client that [DAXClient] calls. The library client is the real one unless a
// [DAXDialer] says otherwise, so a test can run the client against a fake cluster.
type DAXBackend interface {
	BatchGetItem(
		ctx context.Context, input *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
	Query(
		ctx context.Context, input *dynamodb.QueryInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.QueryOutput, error)
	Close() error
}

// DAXDialer builds the library client of a cluster from its configuration (it may block while the cluster is asked
// for its members). [WithDAXDialer] replaces the default, which is the library's own.
type DAXDialer func(conf dax.Config) (DAXBackend, error)

func dialDAX(conf dax.Config) (DAXBackend, error) {
	inner, err := dax.New(conf)
	if err != nil {
		return nil, fmt.Errorf("%w", err) // the caller names the build
	}

	return inner, nil
}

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
	inner    DAXBackend
	buildErr error
	ready    chan struct{}
	gone     chan struct{}
	tracing  reltracing.Providers
	// retries is the number of extra attempts of a read that failed with a closed connection (see [daxUnknown]).
	retries int
	mu      sync.RWMutex
	closed  bool
}

func newDAXClient(tracing reltracing.Providers, retries int) *DAXClient {
	return &DAXClient{ready: make(chan struct{}), gone: make(chan struct{}), tracing: tracing, retries: retries}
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
	var out *dynamodb.BatchGetItemOutput

	err := c.read(ctx, "BatchGetItem", func(ctx context.Context) error {
		var callErr error

		out, callErr = c.inner.BatchGetItem(ctx, input, opts...)

		return wrapDAX("BatchGetItem", callErr)
	})

	return out, err
}

// Query reads through the cluster.
func (c *DAXClient) Query(
	ctx context.Context, input *dynamodb.QueryInput, opts ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	var out *dynamodb.QueryOutput

	err := c.read(ctx, "Query", func(ctx context.Context) error {
		var callErr error

		out, callErr = c.inner.Query(ctx, input, opts...)

		return wrapDAX("Query", callErr)
	})

	return out, err
}

// read makes one call of the library as one span: it waits for the build, holds the read lock (Close waits for the
// call), checks the client before each attempt and retries a closed connection (see [retryDAXRead]).
func (c *DAXClient) read(ctx context.Context, method string, call func(ctx context.Context) error) error {
	ctx, span := c.start(ctx, method)
	defer span.End()

	err := c.waitReady(ctx)
	if err != nil {
		endSpan(span, err)

		return wrapDAX(method, err)
	}

	// the read lock keeps Close from closing the library client under the call
	c.mu.RLock()
	defer c.mu.RUnlock()

	return retryDAXRead(ctx, span, method, c.retries, c.usable, call)
}

// retryDAXRead makes the attempts of one read of the cluster and ends the span of the call: it records the outcome
// and the number of attempts (dax.attempts). usable is checked before each attempt (the client may be closed during
// the retries) and its error stops the loop. An API error with the code [daxUnknown] is tried again, up to retries
// extra attempts, with no wait, within ctx. Each failed attempt that is followed by another is an event of the span;
// the last failure is recorded once, when the span ends. [DAXClient] calls it; the tests reach it through
// [WithDAXDialer] and a fake cluster.
func retryDAXRead(
	ctx context.Context, span reltracing.Span, method string, retries int, usable func() error,
	call func(ctx context.Context) error,
) error {
	policy := retryread.Policy{
		Retries:   retries,
		Retryable: daxRetryable,
		Before:    func() error { return wrapDAX(method, usable()) },
		Failed: func(_ int, err error, retrying bool) {
			if retrying {
				span.RecordError(err)
			}
		},
	}

	attempts, err := retryread.Run(ctx, policy, call)
	endSpan(span, err)
	span.SetAttributes(attribute.Int("dax.attempts", attempts))

	if err != nil {
		return fmt.Errorf("after %d attempt(s): %w", attempts, err)
	}

	return nil
}

// daxUnknown is the code that the library gives to an error it cannot name. A connection that the cluster closed (a
// pooled connection after an outage or a failover) comes back as "unknown error: EOF" with this code: the cause is
// flattened to text, so the code is the only signal. The library retries throttles and its own codes only, so a closed
// pooled connection would fail one call each.
const daxUnknown = "Unknown"

// daxRetryable tells the errors that are tried again: an API error with the code [daxUnknown]. The code is broader
// than a closed connection: the library also gives it to a server reply whose code it does not map and to a decode
// error. All of them are tried again (a read that runs twice is harmless) and are classed as an unavailable cluster
// by the segment provider, which decides by the code only.
func daxRetryable(err error) bool {
	api, ok := errors.AsType[smithy.APIError](err)

	return ok && api.ErrorCode() == daxUnknown
}

// attach gives the client the result of its build. A client that was closed meanwhile closes the library client at
// once.
func (c *DAXClient) attach(inner DAXBackend, err error) {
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

		select {
		case <-c.ready:
			return fmt.Errorf("DAX: %w", ctx.Err()) // built meanwhile: the context ended, the client is not pending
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

	client := newDAXClient(f.tracing, conf.ReadRetries)

	background := context.WithoutCancel(ctx)
	dial := f.daxDial
	if dial == nil {
		dial = dialDAX
	}

	// the goroutine is counted by the factory: [Factory.Wait] joins it at shutdown
	f.daxBuilds.Go(func() {
		var inner DAXBackend

		var err error

		// a panic of the library is a failed build, so the calls that wait are told
		panicErr := panicguard.Call(background, "DAX client build", func() { inner, err = dial(conf) })
		if panicErr != nil {
			err = panicErr
		}

		if err != nil {
			err = fmt.Errorf("connection: DAX client: %w", err)
		}

		client.attach(inner, err)
	})

	return client
}

// wrapDAX names the operation in the error of the library and keeps the error for [errors.As].
func wrapDAX(method string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("DAX %s: %w", method, err)
}

// WithDAXDialer sets the function that builds the library client of a DAX cluster (default: the library's own
// constructor). A test gives a fake cluster here; nothing else in the client changes.
func WithDAXDialer(dial DAXDialer) Option {
	return func(f *Factory) { f.daxDial = dial }
}

// Wait waits for the background builds of the DAX clients that this factory started, within ctx, and returns an error
// that says how many are still running when ctx ends first. A build that ends after its client was closed closes the
// library client itself, so a shutdown calls it after the connections were dropped (see [Factory.Replace]).
func (f *Factory) Wait(ctx context.Context) error {
	err := f.daxBuilds.Wait(ctx)
	if err != nil {
		return fmt.Errorf("connection: DAX client builds: %w", err)
	}

	return nil
}
