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
)

type ctxKey struct{}

// With returns a context that carries logger. The pointer is stored as it is. A nil logger leaves ctx unchanged.
func With(ctx context.Context, logger *slog.Logger) context.Context {
	if logger == nil {
		return ctx
	}

	return context.WithValue(ctx, ctxKey{}, logger)
}

// From returns the logger that ctx carries (the same pointer that [With] stored), or [slog.Default] when it
// carries none.
func From(ctx context.Context) *slog.Logger {
	logger, ok := ctx.Value(ctxKey{}).(*slog.Logger)
	if !ok || logger == nil {
		return slog.Default()
	}

	return logger
}
