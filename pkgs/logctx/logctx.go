// Package logctx carries a [*slog.Logger] in a context, so that a function pulls the logger of the request or of the
// run from its context instead of taking it as a parameter. The logger is put in once, at the edge (the start of a
// run, a request); code below it calls [From].
//
//	ctx = logctx.With(ctx, logger)
//	logctx.From(ctx).InfoContext(ctx, "started")
//
// As in the standard library, a nil context panics in both functions. A context made fresh (for example
// [context.Background]) loses the logger unless it is carried over with [With]; [context.WithoutCancel] keeps it.
package logctx

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"
)

// ComponentKey is the attribute that names the kind of component whose background work logs a line.
const ComponentKey = "component"

type ctxKey struct{}

// Component returns a child of logger whose lines carry component=name. A component derives it once, from the service
// logger it was built with, and puts it in the context of its own work with [With]; it never hands the child to
// another component. logger must not be nil.
func Component(logger *slog.Logger, name string) *slog.Logger {
	return logger.With(slog.String(ComponentKey, name))
}

// With returns a context that carries logger. The pointer is stored as it is. A nil logger leaves ctx unchanged.
func With(ctx context.Context, logger *slog.Logger) context.Context {
	if logger == nil {
		return ctx
	}

	return context.WithValue(ctx, ctxKey{}, logger)
}

// From returns the logger that ctx carries (the same pointer that [With] stored). A context of a request served
// behind the logging middleware carries the logger of the request without [With]: it is built the first time it is asked
// for and is the same for the whole request ([logging.FromContext]). Otherwise it is [slog.Default].
func From(ctx context.Context) *slog.Logger {
	logger, ok := ctx.Value(ctxKey{}).(*slog.Logger)
	if !ok || logger == nil {
		return logging.FromContext(ctx)
	}

	return logger
}
