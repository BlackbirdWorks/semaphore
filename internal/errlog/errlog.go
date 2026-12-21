// Package errlog logs an error that work does not stop for: a best-effort close, a cleanup, a deadline that could not
// be set. The logger is the one in the context ([logctx.From]). The call takes the error as an argument, so nothing is
// discarded, and a nil error costs one comparison.
//
// The record carries the name of the call and the error text. Callers pass errors of the transport and of the
// operating system: never put a flag key, a targeting key or user data in them.
package errlog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// Warn logs err at the warn level when it is not nil (at the debug level when it is [context.Canceled]). call names the
// work that failed.
func Warn(ctx context.Context, call string, err error) {
	if err == nil {
		return
	}

	level := slog.LevelWarn
	if errors.Is(err, context.Canceled) {
		// work that ends because its context ended is the normal end of a loop, not a fault
		level = slog.LevelDebug
	}

	logctx.From(ctx).LogAttrs(ctx, level, "ignored error", slog.String("call", call), slog.Any("error", err))
}

// Debug logs err at the debug level when it is not nil: for failures that are normal in the life of a connection (a
// peer that is gone), where a warning would only be noise. call names the work that failed.
func Debug(ctx context.Context, call string, err error) {
	if err == nil {
		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelDebug, "ignored error", slog.String("call", call), slog.Any("error", err))
}

// Err returns err and drops the first result. It lets a call that returns a count and an error, such as a Write, pass
// its error on: errlog.Warn(ctx, "Write", errlog.Err(w.Write(p))).
func Err[T any](_ T, err error) error {
	return err
}

// ErrRead is [Err] for a read: the end of the data ([io.EOF]) is the normal end of a bounded read, not an error.
func ErrRead[T any](_ T, err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}

	return err
}

// Kind logs that err happened, at the debug level, without its text: the record names the call and the type of the
// error. It is for errors whose text can carry a key or an identifier, such as the reply of a data store.
func Kind(ctx context.Context, call string, err error) {
	if err == nil {
		return
	}

	logctx.From(ctx).LogAttrs(
		ctx, slog.LevelDebug, "ignored error", slog.String("call", call), slog.String("errorType", fmt.Sprintf("%T", err)),
	)
}
