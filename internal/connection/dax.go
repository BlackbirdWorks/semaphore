package connection

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-dax-go-v2/dax"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	reltracing "github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// ErrNoDAX is returned by [Factory.DAX] for a connection that names no DAX endpoint.
var ErrNoDAX = errors.New("connection: no DAX endpoint")

// daxScope is the instrumentation scope of the spans of the DAX client.
const daxScope = "semaphore/connection/dax"

// DAXClient is the client of a DAX cluster: the reads the relay makes through the cluster, each recorded as an
// OpenTelemetry client span. The DAX client takes no middleware, so the spans are made here: the same attributes as
// the spans of the DynamoDB client of the SDK (rpc.system, rpc.service, rpc.method) plus dax.accelerated=true. The
// protocol of DAX carries no trace context, so nothing is propagated to the cluster. The reads are made with the
// client of the library, which takes the types of the SDK.
type DAXClient struct {
	inner   *dax.Dax
	tracing reltracing.Providers
}

// Close stops the background refresh of the cluster members and closes the connections.
func (c *DAXClient) Close() error {
	err := c.inner.Close()
	if err != nil {
		return fmt.Errorf("connection: DAX close: %w", err)
	}

	return nil
}

// BatchGetItem reads through the cluster.
func (c *DAXClient) BatchGetItem(
	ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	ctx, span := c.start(ctx, "BatchGetItem")
	defer span.End()

	out, err := c.inner.BatchGetItem(ctx, in, opts...)
	endSpan(span, err)

	return out, wrapDAX("BatchGetItem", err)
}

// Query reads through the cluster.
func (c *DAXClient) Query(
	ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	ctx, span := c.start(ctx, "Query")
	defer span.End()

	out, err := c.inner.Query(ctx, in, opts...)
	endSpan(span, err)

	return out, wrapDAX("Query", err)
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
// region of the DynamoDB client. The library asks the cluster for its members while it is built, so the first call
// can wait for the network; the factory closes the client with its connection.
func (f *Factory) DAX(ctx context.Context, name string) (*DAXClient, error) {
	var (
		client  *DAXClient
		kindErr error
		buildEr error
	)

	err := f.withEntry(ctx, name, false, func(ent *entry, cfg *aws.Config) {
		spec, isAWS := ent.spec.(*AWSSpec)

		switch {
		case ent.kind != KindDynamoDB || !isAWS:
			kindErr = &KindError{Name: name, Want: KindDynamoDB, Got: ent.kind}
		case spec.DAXEndpoint == "":
			kindErr = ErrNoDAX
		case ent.dax == nil:
			ent.dax, buildEr = f.newDAX(cfg, spec.DAXEndpoint)
		}

		client = ent.dax
	})
	if err != nil {
		return nil, err
	}

	if kindErr != nil {
		return nil, kindErr
	}

	return client, buildEr
}

func (f *Factory) newDAX(cfg *aws.Config, endpoint string) (*DAXClient, error) {
	conf := dax.NewConfig(*cfg, endpoint)
	conf.WriteRetries = 0 // the relay only reads

	inner, err := dax.New(conf)
	if err != nil {
		return nil, fmt.Errorf("connection: DAX client: %w", err)
	}

	return &DAXClient{inner: inner, tracing: f.tracing}, nil
}

// wrapDAX names the operation in the error of the library and keeps the error for [errors.As].
func wrapDAX(method string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("DAX %s: %w", method, err)
}
