//go:build docker

package polling_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// A steady-state pass (nothing changed) on a real S3 client with tracing on makes a number of spans that grows with
// the number of flag files: the numbers are in the docs ("What is traced"). The pass is the one trace of its spans.
func TestSource_Poll_S3SpanVolumeOfASteadyPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		files     int
		wantSpans int
		// spread puts each flag file in a folder of its own: a pass asks for each of them (a HeadObject) instead of
		// listing the one folder they share.
		spread bool
	}{
		{name: "one flag file in one folder", files: 1, wantSpans: 23},
		{name: "ten flag files in one folder", files: 10, wantSpans: 23},
		{name: "one flag file in a folder of its own", files: 1, spread: true, wantSpans: 23},
		{name: "ten flag files, each in a folder of its own", files: 10, spread: true, wantSpans: 122},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			srv := gopherstack.Connect(t)
			bucket := srv.CreateBucket(t, "volume")

			var setFile strings.Builder

			setFile.WriteString("apiKeys: [key-s]\nflags:\n")

			for i := range tt.files {
				key := fmt.Sprintf("flags/f-%02d.yaml", i)
				if tt.spread {
					key = fmt.Sprintf("folder-%02d/f.yaml", i)
				}

				srv.PutObject(t, bucket, key, []byte(flagFile(i+1)))

				setFile.WriteString("  - {key: " + key + "}\n")
			}

			srv.PutObject(t, bucket, setsPrefix+"s.yaml", []byte(setFile.String()))

			providers := tracing.New(provider, nil, nil)
			fac := connection.New(connection.WithTracing(providers))
			require.NoError(t, fac.Replace(map[string]connection.Spec{connCtl: s3Spec(srv.Endpoint, bucket)}))

			store := s3store.New(fac, connCtl, bucket)

			src, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connCtl: {Store: store, Lister: store}},
				Sources:  []polling.SourceSpec{{Connection: connCtl, Prefix: setsPrefix}},
				Tracing:  providers,
			})
			require.NoError(t, err)

			_, err = pass(t, src)
			require.NoError(t, err)

			before := len(sink.Ended())

			_, err = pass(t, src)
			require.NoError(t, err)

			got := len(sink.Ended()) - before
			assert.Equal(t, tt.wantSpans, got)
		})
	}
}
