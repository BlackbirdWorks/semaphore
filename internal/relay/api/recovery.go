package api

import (
	"bufio"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime"

	"github.com/blackbirdworks/huma-middleware/middleware/recovery"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

const (
	maxPanicValueRunes = 512
	maxPanicStackBytes = 4096
)

func (s *Server) recovery(listener string) middleware.Func {
	debug := s.settings.Debug
	metrics := s.services.Metrics

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tracker := &panicTrackWriter{ResponseWriter: w}

			var out http.ResponseWriter = tracker
			if _, ok := w.(http.Hijacker); ok {
				out = hijackTrackWriter{tracker}
			}

			defer func() {
				if recovered := recover(); recovered != nil {
					recoverRequest(recovered, tracker, r, listener, debug, metrics)
				}
			}()

			next.ServeHTTP(out, r)
		})
	}
}

func recoverRequest(
	recovered any, tracker *panicTrackWriter, r *http.Request, listener string, debug bool, metrics *metric.Metrics,
) {
	err, ok := recovered.(error)
	if ok && errors.Is(err, http.ErrAbortHandler) {
		panic(http.ErrAbortHandler)
	}

	capped := stringsx.TruncateRunes(fmt.Sprint(recovered), maxPanicValueRunes)
	panicErr := &recovery.PanicError{Value: capped}
	ctx := r.Context()

	stack := make([]byte, maxPanicStackBytes)
	stackLen := runtime.Stack(stack, false)

	requestlog.From(ctx).LogAttrs(
		ctx, slog.LevelError, "panic recovered",
		slog.String("panic", capped),
		slog.String("stack", string(stack[:stackLen])),
	)

	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.RecordError(panicErr, trace.WithStackTrace(true))
		span.SetStatus(codes.Error, panicErr.Error())

		if !tracker.wrote {
			span.SetAttributes(attribute.Int("http.response.status_code", http.StatusInternalServerError))
		}
	}

	metrics.IncHTTPPanic(listener)
	requestlog.RecordError(ctx, panicErr)

	if tracker.wrote {
		return
	}

	helper.WriteError(tracker, r, panicErr, debug)
}

type panicTrackWriter struct {
	http.ResponseWriter

	wrote bool
}

func (w *panicTrackWriter) WriteHeader(code int) {
	// An informational status (e.g. 103 Early Hints) does not start the final response.
	if code < http.StatusContinue || code >= http.StatusOK || code == http.StatusSwitchingProtocols {
		w.wrote = true
	}

	w.ResponseWriter.WriteHeader(code)
}

func (w *panicTrackWriter) Write(p []byte) (int, error) {
	w.wrote = true

	n, err := w.ResponseWriter.Write(p)
	if err != nil {
		return n, fmt.Errorf("%w", err)
	}

	return n, nil
}

func (w *panicTrackWriter) Flush() { _ = w.FlushError() }

func (w *panicTrackWriter) FlushError() error {
	w.wrote = true

	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

func (w *panicTrackWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type hijackTrackWriter struct {
	*panicTrackWriter
}

func (w hijackTrackWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.panicTrackWriter.wrote = true

	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, fmt.Errorf("%w", err)
	}

	return conn, rw, nil
}
