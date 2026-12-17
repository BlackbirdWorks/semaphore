package slogutil

import (
	"context"
	"log/slog"
	"sync"
)

// ContextHandler is a log handler that discards the records and keeps the context that each one was logged with, so
// that a test can tell which context the code under test logged with.
type ContextHandler struct {
	slog.Handler

	ctxs []context.Context
	mu   sync.Mutex
}

// NewContextHandler returns an empty handler.
func NewContextHandler() *ContextHandler {
	return &ContextHandler{Handler: slog.DiscardHandler}
}

// Contexts returns the contexts that the code logged with, in order.
func (h *ContextHandler) Contexts() []context.Context {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]context.Context(nil), h.ctxs...)
}

// Enabled implements [slog.Handler]: it is asked, with the context of the call, before every record.
func (h *ContextHandler) Enabled(ctx context.Context, _ slog.Level) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.ctxs = append(h.ctxs, ctx)

	return false
}
