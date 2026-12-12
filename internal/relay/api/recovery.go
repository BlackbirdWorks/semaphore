package api

import (
	"context"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/huma-middleware/middleware/recovery"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

// maxPanicValueRunes bounds the text of a panic value that reaches a client (debug mode) or the access log. It is the
// bound that the recovery middleware applies to its log record and span.
const maxPanicValueRunes = 1024

// recovery is the panic recovery of a listener: the recovery middleware of huma-middleware, which logs the panic with
// the stack, marks the span and answers 500 when no response had started. The relay adds the 500 body of its own
// error model, the error of the request that the access log reports, and the count of recovered panics.
func (s *Server) recovery(listener string) middleware.Func {
	debug := s.settings.Debug
	metrics := s.services.Metrics

	handler := recovery.Handler(
		recovery.WithRequestHandler(func(w http.ResponseWriter, r *http.Request, recovered any) {
			helper.WriteError(w, r, newPanicError(recovered), debug)
		}),
		recovery.WithOnPanic(func(ctx context.Context, recovered any, _ bool) {
			metrics.IncHTTPPanic(listener)
			requestlog.RecordError(ctx, newPanicError(recovered))
		}),
	)

	return middleware.Func(handler)
}

// panicError is the error of a recovered panic: the text of the value, bounded.
type panicError struct{ text string }

func newPanicError(recovered any) error {
	return &panicError{text: stringsx.TruncateRunes(fmt.Sprint(recovered), maxPanicValueRunes)}
}

func (e *panicError) Error() string { return "panic: " + e.text }
