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

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

func TestLogs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		do   func(context.Context, error)
		err  error
		want string
	}{
		{"warn logs at warn", func(c context.Context, e error) { errlog.Warn(c, "Close", e) }, errors.New("boom"), "level=WARN"},
		{"warn of a cancel is debug", func(c context.Context, e error) { errlog.Warn(c, "Close", e) }, context.Canceled, "level=DEBUG"},
		{"debug logs at debug", func(c context.Context, e error) { errlog.Debug(c, "Close", e) }, errors.New("boom"), "level=DEBUG"},
		{"nil error is silent", func(c context.Context, e error) { errlog.Warn(c, "Close", e) }, nil, ""},
		{"nil error is silent at debug", func(c context.Context, e error) { errlog.Debug(c, "Close", e) }, nil, ""},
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

	boom := errors.New("boom")

	assert.Equal(t, boom, errlog.Err(1, boom))
	assert.NoError(t, errlog.Err("x", nil))
	assert.Equal(t, boom, errlog.ErrRead(1, boom))
	assert.NoError(t, errlog.ErrRead(1, io.EOF))
	assert.NoError(t, errlog.ErrRead(1, fmt.Errorf("copy: %w", io.EOF)))
}
