package slogkit_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

const (
	wantTraceID = "0102030405060708090a0b0c0d0e0f10"
	wantSpanID  = "0102030405060708"
	formatJSON  = "json"
)

func spanContext() context.Context {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:  trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
	})

	return trace.ContextWithSpanContext(context.Background(), sc)
}

// A line logged with the context of a valid span has its trace and span IDs exactly once, whatever carries them
// already; a line logged without a span has none.
func TestHandler_TraceIDs(t *testing.T) {
	t.Parallel()

	ids := []any{slog.String("trace_id", wantTraceID), slog.String("span_id", wantSpanID)}

	tests := []struct {
		log       func(logger *slog.Logger)
		name      string
		format    string
		wantCount int
	}{
		{
			name: "added from the context", format: formatJSON, wantCount: 1,
			log: func(logger *slog.Logger) { logger.InfoContext(spanContext(), "x") },
		},
		{
			name: "added from the context, logfmt", format: "logfmt", wantCount: 1,
			log: func(logger *slog.Logger) { logger.InfoContext(spanContext(), "x") },
		},
		{
			name: "the logger has them", format: formatJSON, wantCount: 1,
			log: func(logger *slog.Logger) { logger.With(ids...).InfoContext(spanContext(), "x") },
		},
		{
			name: "the logger has them in a group of no key, and a group after it", format: formatJSON, wantCount: 1,
			log: func(logger *slog.Logger) {
				inline := slog.Attr{Value: slog.GroupValue(
					slog.String("trace_id", wantTraceID), slog.String("span_id", wantSpanID))}

				logger.With(inline).WithGroup("g").InfoContext(spanContext(), "x")
			},
		},
		{
			name: "a value that resolves to the IDs", format: formatJSON, wantCount: 1,
			log: func(logger *slog.Logger) {
				logger.InfoContext(spanContext(), "x", slog.Any("", idsValuer{}))
			},
		},
		{
			name: "the record has them", format: formatJSON, wantCount: 1,
			log: func(logger *slog.Logger) { logger.InfoContext(spanContext(), "x", ids...) },
		},
		{
			name: "no span in the context", format: formatJSON, wantCount: 0,
			log: func(logger *slog.Logger) { logger.InfoContext(context.Background(), "x") },
		},
		{
			name: "a log call with no context", format: formatJSON, wantCount: 0,
			log: func(logger *slog.Logger) { logger.Info("x") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			logger, err := slogkit.New(tt.format, "debug", slogkit.WithWriter(&out))
			require.NoError(t, err)

			tt.log(logger.Slog)

			line := out.String()
			assert.Equal(t, tt.wantCount, strings.Count(line, "trace_id"), line)
			assert.Equal(t, tt.wantCount, strings.Count(line, "span_id"), line)

			if tt.wantCount == 1 {
				assert.Contains(t, line, wantTraceID)
				assert.Contains(t, line, wantSpanID)
			}
		})
	}
}

// idsValuer is a value that resolves to a group of no key with the IDs.
type idsValuer struct{}

func (idsValuer) LogValue() slog.Value {
	return slog.GroupValue(slog.String("trace_id", wantTraceID), slog.String("span_id", wantSpanID))
}

// A key of the same name under a group is not the ID: the line has the top-level IDs as well.
func TestHandler_TraceIDs_Group(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	logger, err := slogkit.New("json", "debug", slogkit.WithWriter(&out))
	require.NoError(t, err)

	logger.Slog.WithGroup("g").
		With(slog.String("trace_id", "local")).
		LogAttrs(spanContext(), slog.LevelInfo, "x", slog.String("trace_id", "again"))

	line := out.String()
	assert.Contains(t, line, `"g.trace_id":"local"`)
	assert.Contains(t, line, `"g.trace_id":"again"`)
	assert.Contains(t, line, `"trace_id":"`+wantTraceID+`"`)
	assert.Contains(t, line, `"span_id":"`+wantSpanID+`"`)
}
