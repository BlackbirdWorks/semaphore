// Package panicguard keeps a panic in background work from taking the process down: the work runs under a recover that
// logs the panic once, at the error level, and hands control back to the caller, which decides how to go on (the next
// pass of a loop, the end of a one-shot goroutine).
//
// The logger is the one in the context ([logctx.From]), so a component logs with its own component attribute. The
// record carries the panic value as text and the stack, both cut to a fixed size: nothing else (no request, no
// configuration, no flag content). The panic value is printed with %v only, so an error that wraps a secret would print
// it: work that handles secrets must not panic with them.
//
// Do not use it in start-up or shutdown code: a panic there is meant to stop the process.
package panicguard

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	// Message is the text of the record of a recovered panic, for those who search the logs for it.
	Message = "panic recovered in background work"

	maxValueBytes = 512
	maxStackBytes = 4096
)

// ErrPanic is wrapped by the error that [Call] returns for a recovered panic.
var ErrPanic = errors.New("panic recovered")

// Call runs f. A panic of f is logged (see [Report]) and returned as an error that wraps [ErrPanic]; a function that
// returns normally yields nil. name says which work it was.
func Call(ctx context.Context, name string, work func()) (err error) {
	defer func() {
		if v := recover(); v != nil {
			Report(ctx, name, v)

			err = fmt.Errorf("%s: %w", name, ErrPanic)
		}
	}()

	work()

	return nil
}

// Go starts f in a new goroutine under [Call]: a panic is logged and the goroutine ends, the process lives on.
func Go(ctx context.Context, name string, work func()) {
	go func() { _ = Call(ctx, name, work) }()
}

// MessageOutside is the text of the record of a panic that the guard around the middleware of a listener recovered.
const MessageOutside = "panic recovered outside the request middleware"

// Report logs a recovered panic value v of the work called name. It must be called by the deferred function that
// recovered, so that the stack still shows the panic.
func Report(ctx context.Context, name string, v any) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelError, Message, attrs(name, v)...)
}

// ReportOutside is [Report] for the guard around the middleware of a listener: the record has [MessageOutside]. It
// must be called by the deferred function that recovered.
func ReportOutside(ctx context.Context, name string, v any) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelError, MessageOutside, attrs(name, v)...)
}

// attrs are the attributes of the record of a panic: the work, the value and the stack, cut to a fixed size.
func attrs(name string, v any) []slog.Attr {
	return []slog.Attr{
		slog.String("work", name),
		slog.String("panic", clip(fmt.Sprintf("%v", v), maxValueBytes)),
		slog.String("stack", stack()),
	}
}

func stack() string {
	buf := make([]byte, maxStackBytes)

	return string(buf[:runtime.Stack(buf, false)])
}

func clip(s string, limit int) string {
	if len(s) <= limit {
		return s
	}

	return strings.ToValidUTF8(s[:limit], "") + "..."
}
