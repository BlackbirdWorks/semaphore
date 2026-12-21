package errlog_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

var errBoom = errors.New("boom")

func warn(c context.Context, e error) { errlog.Warn(c, "Close", e) }

func debug(c context.Context, e error) { errlog.Debug(c, "Close", e) }

func kind(c context.Context, e error) { errlog.Kind(c, "Close", e) }

func TestLogs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		do   func(context.Context, error)
		err  error
		want string
	}{
		{"warn logs at warn", warn, errBoom, "level=WARN"},
		{"warn of a cancel is debug", warn, context.Canceled, "level=DEBUG"},
		{"debug logs at debug", debug, errBoom, "level=DEBUG"},
		{"kind logs the type, not the text", kind, errBoom, "errorType=*errors.errorString"},
		{"nil error is silent at kind", kind, nil, ""},
		{"nil error is silent", warn, nil, ""},
		{"nil error is silent at debug", debug, nil, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			tt.do(logctx.With(t.Context(), logger), tt.err)

			if tt.want == "" {
				assert.Empty(t, buf.String())

				return
			}

			assert.Contains(t, buf.String(), tt.want)
			assert.Contains(t, buf.String(), "call=Close")
		})
	}
}

func TestErr(t *testing.T) {
	t.Parallel()

	require.ErrorIs(t, errlog.Err(1, errBoom), errBoom)
	require.NoError(t, errlog.Err("x", nil))
	require.ErrorIs(t, errlog.ErrRead(1, errBoom), errBoom)
	require.NoError(t, errlog.ErrRead(1, io.EOF))
	require.NoError(t, errlog.ErrRead(1, fmt.Errorf("copy: %w", io.EOF)))
}
