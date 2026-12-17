package opentelemetry

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"sync"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc/status"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// exportRemindEvery is the time after which an export that keeps failing logs a reminder.
const exportRemindEvery = 15 * time.Minute

// stateExporter tells the state of the export of the spans in the log, and only when it changes: the first batch that
// was delivered, the export starting to fail (one warning however many batches fail, a reminder every fifteen
// minutes) and its recovery. It wraps the exporter of the SDK, so every failure is seen where it is returned.
type stateExporter struct {
	sdktrace.SpanExporter

	lastTold time.Time
	log      *slog.Logger
	mu       sync.Mutex
	failed   int
	working  bool
	failing  bool
}

// withExportState wraps exporter; the lines go to log.
func withExportState(log *slog.Logger, exporter sdktrace.SpanExporter) *stateExporter {
	return &stateExporter{SpanExporter: exporter, log: log}
}

// ExportSpans implements [sdktrace.SpanExporter].
func (e *stateExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	err := e.SpanExporter.ExportSpans(ctx, spans)

	e.note(ctx, len(spans), err)

	if err != nil {
		return &toldError{err: fmt.Errorf("export spans: %w", err)}
	}

	return nil
}

// toldError is a failed export that the state lines report: the error handler of the SDK, which sees the same
// error, leaves it out, so that it is neither lost nor logged for every batch.
type toldError struct{ err error }

// Error implements error.
func (e *toldError) Error() string { return e.err.Error() }

// Unwrap returns the error of the exporter.
func (e *toldError) Unwrap() error { return e.err }

// httpStatusText finds the status of a response of the OTLP HTTP exporter in its error text ("...: 404 Not Found"); the
// text is never logged, only the number.
var httpStatusText = regexp.MustCompile(`: ([1-5]\d\d) [A-Za-z]`)

// httpStatusOf is the HTTP status the receiver answered with, 0 when the error holds none.
func httpStatusOf(err error) int {
	match := httpStatusText.FindStringSubmatch(err.Error())
	if match == nil {
		return 0
	}

	code, convErr := strconv.Atoi(match[1])
	if convErr != nil {
		return 0
	}

	return code
}

func (e *stateExporter) note(ctx context.Context, spans int, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := clock.Mono()

	if err == nil {
		switch {
		case e.failing:
			e.log.LogAttrs(ctx, slog.LevelInfo, "trace export recovered",
				slog.Int("failedBatches", e.failed), slog.Int("spans", spans))
		case !e.working:
			e.log.LogAttrs(ctx, slog.LevelInfo, "trace export delivered its first batch", slog.Int("spans", spans))
		}

		e.working, e.failing, e.failed = true, false, 0

		return
	}

	e.failed++

	if e.failing && now.Sub(e.lastTold) < exportRemindEvery {
		return
	}

	e.failing, e.lastTold = true, now
	class := connectcheck.ClassOf(err)
	attrs := []slog.Attr{
		slog.String("error", string(class)), slog.String("cause", connectcheck.Cause(class)),
		slog.Int("failedBatches", e.failed),
	}

	if code, ok := status.FromError(err); ok {
		attrs = append(attrs, slog.String("grpcStatus", code.Code().String()))
	}

	if code := httpStatusOf(err); code != 0 {
		attrs = append(attrs, slog.Int("httpStatus", code))
	}

	e.log.LogAttrs(ctx, slog.LevelWarn, "trace export is failing: spans are dropped until it recovers", attrs...)
}
