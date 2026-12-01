//go:build docker

package relaycore_test

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// A pass of the flag sources on a real S3 emulator is one trace: the span of the pass, and the list, the HEAD and the
// reads of the pass as client spans (the ones that the AWS SDK records) under it. The pass is background work: it is
// the root of its trace, not a child of a request.
func TestE2E_FlagSourcesS3Traces(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "traced")

	doc := "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n" + flagTail("    - {connection: src, prefix: flagsets/}\n", "")

	store := &flagStore{
		env: map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey},
		put: func(key string, data []byte) { srv.PutObject(t, bucket, key, data) },
		remove: func(key string) {
			_, err := srv.S3Client(t).DeleteObject(t.Context(), &s3.DeleteObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(key),
			})
			require.NoError(t, err)
		},
		doc: doc,
		tune: func(d *relaycore.Deps) {
			d.Tracing = tracing.New(provider, nil, nil)
		},
		after: func(t *testing.T, poll func()) {
			t.Helper()

			poll()

			var (
				passes []sdktrace.ReadOnlySpan
				calls  []sdktrace.ReadOnlySpan
			)

			for _, span := range sink.Ended() {
				switch {
				case span.Name() == "flagsource.pass":
					passes = append(passes, span)
				case strings.HasPrefix(span.Name(), "S3."):
					calls = append(calls, span)
				}
			}

			require.NotEmpty(t, passes)
			require.NotEmpty(t, calls)

			ids := map[trace.SpanID]sdktrace.ReadOnlySpan{}
			for _, pass := range passes {
				ids[pass.SpanContext().SpanID()] = pass
			}

			for _, call := range calls {
				pass, ok := ids[call.Parent().SpanID()]
				require.True(t, ok, "the request %s is a child of a pass, never an orphan", call.Name())
				assert.Equal(t, pass.SpanContext().TraceID(), call.SpanContext().TraceID())
				assert.Equal(t, trace.SpanKindClient, call.SpanKind())
			}

			for _, pass := range passes {
				assert.False(t, pass.Parent().IsValid(), "a pass is the root of its trace")
			}
		},
	}

	runFlags(t, store)
}
