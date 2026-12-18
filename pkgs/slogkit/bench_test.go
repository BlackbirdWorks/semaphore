package slogkit_test

import (
	"context"
	"log/slog"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// sink is a writer that drops what it gets. The handlers of the standard library are measured through it: the
// logger of the standard library has no handler made to discard the output of another handler.
type sink struct{}

func (sink) Write(p []byte) (int, error) { return len(p), nil }

// logFiveAttrs is the record of the benchmarks: 5 typed attributes, like a request log line.
func logFiveAttrs(ctx context.Context, l *slog.Logger, level slog.Level) {
	l.LogAttrs(ctx, level, "request",
		slog.String("remote_ip", "10.0.0.1"),
		slog.String("host", "localhost:1031"),
		slog.Int("status", 200),
		slog.Int64("size", 1234),
		slog.Duration("latency", 1500*time.Microsecond),
	)
}

func newBenchLogger(tb testing.TB, format string) *slog.Logger {
	tb.Helper()

	l, err := slogkit.New(format, fixtures.LogLevelInfo, slogkit.WithWriter(sink{}))
	require.NoError(tb, err)

	return l.Slog
}

func BenchmarkLogger(b *testing.B) {
	ctx := context.Background()

	tests := []struct {
		logger *slog.Logger
		name   string
		level  slog.Level
	}{
		{name: "json/enabled/5attrs", logger: newBenchLogger(b, protocol.FormatJSON), level: slog.LevelInfo},
		{name: "logfmt/enabled/5attrs", logger: newBenchLogger(b, logfmt), level: slog.LevelInfo},
		{name: "json/disabled/5attrs", logger: newBenchLogger(b, protocol.FormatJSON), level: slog.LevelDebug},
		{name: "stdlib-json/enabled/5attrs", logger: slog.New(slog.NewJSONHandler(sink{}, nil)),
			level: slog.LevelInfo},
		{name: "stdlib-text/enabled/5attrs", logger: slog.New(slog.NewTextHandler(sink{}, nil)),
			level: slog.LevelInfo},
		{name: "stdlib-json-same-keys/enabled/5attrs", logger: slog.New(slog.NewJSONHandler(sink{},
			&slog.HandlerOptions{ReplaceAttr: stdlibKeys})), level: slog.LevelInfo},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				logFiveAttrs(ctx, tt.logger, tt.level)
			}
		})
	}
}

// stdlibKeys is the least a stdlib handler needs to get close to the output of the handler: the key and the
// value of the time and of the level. It still can not order the keys, add the caller or write durations in seconds.
func stdlibKeys(_ []string, attr slog.Attr) slog.Attr {
	switch attr.Key {
	case slog.TimeKey:
		return slog.Float64(slogkit.TimeKey, float64(attr.Value.Time().UnixNano())/1e9)
	case slog.LevelKey:
		return slog.String(slogkit.LevelKey, fixtures.LogLevelInfo)
	}

	return attr
}

// BenchmarkHandler_CallerParallel logs a record that has its caller, from every CPU at once: the lookup of the call
// site is shared by all of them.
func BenchmarkHandler_CallerParallel(b *testing.B) {
	handler := newBenchLogger(b, protocol.FormatJSON).Handler()

	var pcs [1]uintptr
	require.Equal(b, 1, runtime.Callers(1, pcs[:]))

	ctx := context.Background()

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rec := slog.NewRecord(time.Time{}, slog.LevelInfo, "request", pcs[0])
			rec.AddAttrs(slog.Int("status", 200))

			assert.NoError(b, handler.Handle(ctx, rec))
		}
	})
}

// benchValuer is a LogValuer that resolves to a string.
type benchValuer struct{}

func (benchValuer) LogValue() slog.Value { return slog.StringValue("resolved") }

// BenchmarkHandler_Values measures the records that need more than the basic kinds: the trace IDs of a span, a list of
// strings in logfmt, and a struct.
func BenchmarkHandler_Values(b *testing.B) {
	tests := []struct {
		name   string
		format string
		attrs  []slog.Attr
		traced bool
	}{
		{name: "trace", format: protocol.FormatJSON, traced: true, attrs: []slog.Attr{slog.Int("status", 200)}},
		{name: "trace/five attrs", format: protocol.FormatJSON, traced: true, attrs: []slog.Attr{
			slog.String("a", "1"), slog.Int("b", 2), slog.String("c", "3"), slog.Int("d", 4), slog.Bool("e", true),
		}},
		{name: "strings/logfmt", format: logfmt,
			attrs: []slog.Attr{slog.Any("list", []string{"a", "b", "c"})}},
		{name: "struct", format: protocol.FormatJSON,
			attrs: []slog.Attr{slog.Any("conn", connection{Name: "x", N: 2})}},
		{name: "trace/valuer", format: protocol.FormatJSON, traced: true, attrs: []slog.Attr{
			slog.Any("a", benchValuer{}), slog.Any("b", benchValuer{}),
		}},
		{name: "group/long keys", format: protocol.FormatJSON, attrs: []slog.Attr{
			slog.Group("request_group_with_a_long_name", slog.Int("attribute_with_a_long_key_name", 1),
				slog.Int("another_attribute_with_a_long_key", 2)),
		}},
		{name: "group", format: protocol.FormatJSON, attrs: []slog.Attr{
			slog.Group("req", slog.String("method", "GET"), slog.Int("status", 200), slog.Bool("ok", true)),
		}},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			handler := newBenchLogger(b, tt.format).Handler()

			ctx := context.Background()
			if tt.traced {
				ctx = spanContext()
			}

			b.ReportAllocs()

			for b.Loop() {
				rec := slog.NewRecord(time.Time{}, slog.LevelInfo, "request", 0)
				rec.AddAttrs(tt.attrs...)

				require.NoError(b, handler.Handle(ctx, rec))
			}
		})
	}
}
