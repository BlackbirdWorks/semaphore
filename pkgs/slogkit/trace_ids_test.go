package slogkit_test

import (
	"bytes"
	"context"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// The IDs of a span are written as the text that the ID type gives for them, for any ID.
func TestHandler_TraceIDsAreTheirText(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(3, 4))

	for _, format := range []string{formatJSON, "logfmt"} {
		var out bytes.Buffer

		logger, err := slogkit.New(format, "debug", slogkit.WithWriter(&out))
		require.NoError(t, err)

		for range 2000 {
			var traceID trace.TraceID

			var spanID trace.SpanID

			for i := range traceID {
				traceID[i] = byte(rng.UintN(256))
			}

			for i := range spanID {
				spanID[i] = byte(rng.UintN(256))
			}

			traceID[0], spanID[0] = traceID[0]|1, spanID[0]|1

			ctx := trace.ContextWithSpanContext(context.Background(),
				trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID}))

			out.Reset()
			logger.Slog.InfoContext(ctx, "x")

			want := `"trace_id":"` + traceID.String() + `","span_id":"` + spanID.String() + `"`
			if format != formatJSON {
				want = `trace_id=` + traceID.String() + ` span_id=` + spanID.String()
			}

			assert.Contains(t, out.String(), want)
		}
	}
}
