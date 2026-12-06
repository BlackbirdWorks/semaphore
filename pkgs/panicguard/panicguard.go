// Package panicguard keeps a panic in background work from taking the process down: the work runs under a recover that
// logs the panic once, at the error level, and hands control back to the caller, which decides how to go on (the next
// pass of a loop, the end of a one-shot goroutine).
//
// The logger is the one in the context ([logctx.From]), so a component logs with its own component attribute. The
// record carries the TYPE of the panic value (never the value: a third-party panic can carry a connection string or a
// URL) and the stack, cut to a fixed size on a rune boundary: nothing else (no request, no configuration, no flag
// content). The stack prints only pointers for the string, error and map arguments of its frames, so it holds no
// value either.
//
// A log handler that panics while the record is written is recovered and its panic dropped: the guard never fails
// because of its own record.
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
	// stackRead is what is read of the stack before the frames of the guard are cut off.
	stackRead = 2 * maxStackBytes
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
	defer func() { _ = recover() }()

	logctx.From(ctx).LogAttrs(ctx, slog.LevelError, Message, attrs(name, v)...)
}

// ReportOutside is [Report] for the guard around the middleware of a listener: the record has [MessageOutside]. It
// must be called by the deferred function that recovered.
func ReportOutside(ctx context.Context, name string, v any) {
	defer func() { _ = recover() }()

	logctx.From(ctx).LogAttrs(ctx, slog.LevelError, MessageOutside, attrs(name, v)...)
}

// attrs are the attributes of the record of a panic: the work, the type of the value and the stack, cut to a fixed
// size.
func attrs(name string, v any) []slog.Attr {
	return []slog.Attr{
		slog.String("work", name),
		slog.String("panicType", fmt.Sprintf("%T", v)),
		slog.String("stack", stack()),
	}
}

// stack is the stack of the goroutine without the frames of the guard itself (up to the frame of the panic), cut to
// maxStackBytes on a rune boundary.
func stack() string {
	buf := make([]byte, stackRead)
	text := string(buf[:runtime.Stack(buf, false)])

	// the frames of the guard end with the frame of the panic: a function line and its file line follow it
	if at := strings.Index(text, "\npanic("); at >= 0 {
		rest := text[at+1:]

		for range 2 {
			if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
				rest = rest[nl+1:]
			}
		}

		header, _, _ := strings.Cut(text, "\n")
		text = header + "\n" + rest
	}

	return clip(text, maxStackBytes)
}

func clip(s string, limit int) string {
	if len(s) <= limit {
		return s
	}

	return strings.ToValidUTF8(s[:limit], "") + "..."
}
