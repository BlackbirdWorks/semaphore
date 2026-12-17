package slogkit_test

import (
	"context"
	"log/slog"
	"runtime"
	"testing"
	"time"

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

			if err := handler.Handle(ctx, rec); err != nil {
				b.Error(err)
			}
		}
	})
}

// BenchmarkHandler_Values measures the records that need more than the basic kinds: the trace IDs of a span, a list of
// strings in logfmt, and a struct.
func BenchmarkHandler_Values(b *testing.B) {
	tests := []struct {
		traced bool
		name   string
		format string
		attr   slog.Attr
	}{
		{name: "trace", format: protocol.FormatJSON, traced: true, attr: slog.Int("status", 200)},
		{name: "strings/logfmt", format: logfmt, 
			attr: slog.Any("list", []string{"a", "b", "c"})},
		{name: "struct", format: protocol.FormatJSON, 
			attr: slog.Any("conn", connection{Name: "x", N: 2})},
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
				rec.AddAttrs(tt.attr)

				if err := handler.Handle(ctx, rec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
