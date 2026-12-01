package connection

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go/tracing"
	"github.com/aws/smithy-go/tracing/smithyoteltracing"

	reltracing "github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// WithTracing makes the AWS clients of the factory (S3, SQS, and the STS clients that fetch their credentials) record
// spans through the tracing of the AWS SDK itself: the tracer provider of the relay is given to the client options,
// adapted by smithyoteltracing, and the span names, kinds and attributes are what the SDK emits (one client span for
// each operation, with the retry loop, each attempt and the HTTP call below it, all children of the span of the
// context of the call). The SDK does not put a trace context on the requests it sends, and the relay adds nothing to
// make it so. With providers that are not enabled the clients are built without it.
//
// A request that a connection limit refuses never reaches the SDK, so it has no span.
func WithTracing(providers reltracing.Providers) Option {
	return func(f *Factory) { f.tracing = providers }
}

// tracerProvider is the tracer provider of the SDK clients, nil when tracing is off.
func (f *Factory) tracerProvider() tracing.TracerProvider {
	if !f.tracing.Enabled() {
		return nil
	}

	return smithyoteltracing.Adapt(f.tracing.TracerProvider)
}

// SQS returns an SQS client for the connection name, built from the configuration of the connection.
func (f *Factory) SQS(ctx context.Context, name string) (*sqs.Client, error) {
	cfg, err := f.AWSConfig(ctx, name)
	if err != nil {
		return nil, err
	}

	provider := f.tracerProvider()

	return sqs.NewFromConfig(cfg, func(opts *sqs.Options) {
		if provider != nil {
			opts.TracerProvider = provider
		}
	}), nil
}

// stsTracing gives the tracer provider to an STS client.
func stsTracing(provider tracing.TracerProvider) func(*sts.Options) {
	return func(opts *sts.Options) {
		if provider != nil {
			opts.TracerProvider = provider
		}
	}
}
