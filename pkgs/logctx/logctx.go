// Package logctx carries a [*slog.Logger] in a context, so that a function pulls the logger of the run from its
// context instead of taking it as a parameter. The logger is put in once, at the edge (the start of a run); code below
// it calls [From]. The code of the relay that serves a request does not call [From]: the request logger is built by
// the logging middleware when it is first asked for, and that code asks for it with requestlog.From (in
// internal/relay), which tries the logger of this package first.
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

// Lookup returns the logger that ctx carries ([With] stored it) and whether there is one: unlike [From] it does not
// fall back to [slog.Default], so that a caller that knows another source of loggers (the request logger of the relay)
// can ask it when ctx carries none.
func Lookup(ctx context.Context) (*slog.Logger, bool) {
	logger, ok := ctx.Value(ctxKey{}).(*slog.Logger)

	return logger, ok && logger != nil
}

// From returns the logger that ctx carries (the same pointer that [With] stored), or [slog.Default] when it
// carries none.
func From(ctx context.Context) *slog.Logger {
	if logger, ok := Lookup(ctx); ok {
		return logger
	}

	return slog.Default()
}
