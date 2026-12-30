package connection

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/redshiftdata"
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
	return func(f *Factory) {
		f.tracing = providers

		if providers.Enabled() {
			f.sdkTracer = smithyoteltracing.Adapt(providers.TracerProvider)
		}
	}
}

// Tracing returns the providers the factory was given with [WithTracing]: the zero value when tracing is off.
func (f *Factory) Tracing() reltracing.Providers { return f.tracing }

// KinesisOptions are the options that make a Kinesis client built from a configuration of the factory record spans,
// none when tracing is off, so that the client is built as it was.
func (f *Factory) KinesisOptions() []func(*kinesis.Options) {
	if f.sdkTracer == nil {
		return nil
	}

	return []func(*kinesis.Options){func(opts *kinesis.Options) { opts.TracerProvider = f.sdkTracer }}
}

// SQSOptions are the options that make an SQS client built from a configuration of the factory record spans, none when
// tracing is off.
func (f *Factory) SQSOptions() []func(*sqs.Options) {
	if f.sdkTracer == nil {
		return nil
	}

	return []func(*sqs.Options){func(opts *sqs.Options) { opts.TracerProvider = f.sdkTracer }}
}

// RedshiftOptions are the options that make a Redshift Data API client built from a configuration of the factory record
// spans, none when tracing is off.
func (f *Factory) RedshiftOptions() []func(*redshiftdata.Options) {
	if f.sdkTracer == nil {
		return nil
	}

	return []func(*redshiftdata.Options){func(opts *redshiftdata.Options) { opts.TracerProvider = f.sdkTracer }}
}

// SQS returns an SQS client for the connection name, built from the configuration of the connection.
func (f *Factory) SQS(ctx context.Context, name string) (*sqs.Client, error) {
	cfg, err := f.AWSConfig(ctx, name)
	if err != nil {
		return nil, err
	}

	return sqs.NewFromConfig(cfg, func(opts *sqs.Options) {
		if f.sdkTracer != nil {
			opts.TracerProvider = f.sdkTracer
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

// DynamoDB returns the DynamoDB client of the connection name: the same client for every caller until the identity or
// the secrets of the connection change. It records spans like the other clients, and its endpoint is the one of the
// connection.
func (f *Factory) DynamoDB(ctx context.Context, name string) (*dynamodb.Client, error) {
	var (
		client  *dynamodb.Client
		kindErr error
	)

	err := f.withEntry(ctx, name, false, func(ent *entry, cfg *aws.Config) {
		if ent.kind != KindDynamoDB {
			kindErr = &KindError{Name: name, Want: KindDynamoDB, Got: ent.kind}

			return
		}

		if ent.dynamo == nil {
			ent.dynamo = dynamodb.NewFromConfig(*cfg, func(opts *dynamodb.Options) {
				if f.sdkTracer != nil {
					opts.TracerProvider = f.sdkTracer
				}
			})
		}

		client = ent.dynamo
	})
	if err != nil {
		return nil, err
	}

	if kindErr != nil {
		return nil, kindErr
	}

	return client, nil
}
