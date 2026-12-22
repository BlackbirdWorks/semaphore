package slogkit_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

type panicOnceWriter struct {
	buf      bytes.Buffer
	panicked bool
}

func (w *panicOnceWriter) Write(data []byte) (int, error) {
	if !w.panicked {
		w.panicked = true

		panic("writer boom")
	}

	written, err := w.buf.Write(data)
	if err != nil {
		return written, fmt.Errorf("buffer write: %w", err)
	}

	return written, nil
}

func TestHandler_WritePanicDoesNotDeadlock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		format       string
		wantContains string
	}{
		{name: "json handler unlocks after panic", format: formatJSON, wantContains: "second"},
		{name: "logfmt handler unlocks after panic", format: logfmt, wantContains: "second"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			w := &panicOnceWriter{}
			logger, err := slogkit.New(tt.format, "info", slogkit.WithWriter(w))
			require.NoError(t, err)

			assert.Panics(t, func() { logger.Slog.Info("first") })
			assert.NotPanics(t, func() { logger.Slog.Info("second") })
			assert.Contains(t, w.buf.String(), tt.wantContains)
		})
	}
}
