package nilguard_test

import (
	"context"
	"io"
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

	tests := []struct {
		name string
		in   func() context.Context
		want context.Context
	}{
		{name: "nil gives the background context", in: func() context.Context { return nil }, want: context.Background()},
		{name: "a context is returned as it is", in: func() context.Context { return own }, want: own},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, nilguard.ContextOrBackground(tt.in()))
		})
	}
}

func TestLoggerOrDiscard(t *testing.T) {
	t.Parallel()

	own := slog.New(slog.NewTextHandler(io.Discard, nil))

	assert.Same(t, own, nilguard.LoggerOrDiscard(own), "a logger is returned as it is")

	got := nilguard.LoggerOrDiscard(nil)
	require.NotNil(t, got)
	assert.False(t, got.Enabled(context.Background(), slog.LevelError), "the logger of nil discards everything")
}
