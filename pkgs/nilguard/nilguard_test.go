package nilguard_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

type contextKey struct{}

func TestContextOrBackground(t *testing.T) {
	t.Parallel()

	own := context.WithValue(context.Background(), contextKey{}, "own")

	var none context.Context

	assert.Equal(t, context.Background(), nilguard.ContextOrBackground(none), "nil gives the background context")
	assert.Equal(t, own, nilguard.ContextOrBackground(own), "a context is returned as it is")
}

func TestLoggerOrDiscard(t *testing.T) {
	t.Parallel()

	own := slog.New(slog.DiscardHandler)

	assert.Same(t, own, nilguard.LoggerOrDiscard(own), "a logger is returned as it is")

	got := nilguard.LoggerOrDiscard(nil)
	require.NotNil(t, got)
	assert.False(t, got.Enabled(context.Background(), slog.LevelError), "the logger of nil discards everything")
}

func TestDiscard(t *testing.T) {
	t.Parallel()

	got := nilguard.Discard()
	require.NotNil(t, got)
	assert.False(t, got.Enabled(context.Background(), slog.LevelError), "the logger discards everything")
}
