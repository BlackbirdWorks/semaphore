package panicguard_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

var errBad = errors.New("bad")

type custom struct{ code int }

func TestCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run       func()
		name      string
		wantPanic string
		wantLogs  int
		wantErr   bool
		wantCut   bool
	}{
		{name: "no panic", run: func() {}},
		{name: "string", run: func() { panic("boom") }, wantErr: true, wantLogs: 1, wantPanic: "boom"},
		{name: "error", run: func() { panic(errBad) }, wantErr: true, wantLogs: 1, wantPanic: "bad"},
		{name: "custom type", run: func() { panic(custom{code: 7}) }, wantErr: true, wantLogs: 1, wantPanic: "{7}"},
		{
			name: "long value is cut", run: func() { panic(strings.Repeat("x", 5000)) }, wantErr: true, wantLogs: 1,
			wantCut: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			err := panicguard.Call(logctx.With(t.Context(), logger), "work", tt.run)

			if !tt.wantErr {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, panicguard.ErrPanic)
			}

			entries := logs.All()
			require.Len(t, entries, tt.wantLogs)

			for _, entry := range entries {
				fields := entry.ContextMap()

				assert.Equal(t, slog.LevelError, entry.Level)
				assert.Equal(t, panicguard.Message, entry.Message)
				assert.Equal(t, "work", fields["work"])

				if tt.wantCut {
					assert.Less(t, len(fmt.Sprint(fields["panic"])), 600)
				} else {
					assert.Equal(t, tt.wantPanic, fields["panic"])
				}
			}
		})
	}
}

// TestGo: the goroutine of a panicking function ends and the test process lives on.
func TestGo(t *testing.T) {
	t.Parallel()

	logger, _ := slogutil.NewObserver(slog.LevelDebug)
	done := make(chan struct{})

	panicguard.Go(logctx.With(t.Context(), logger), "work", func() {
		defer close(done)

		panic("boom")
	})

	bound, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()

	select {
	case <-done:
	case <-bound.Done():
		assert.Fail(t, "goroutine did not run")
	}
}

// TestReportOutside: the record of the guard around the middleware has its own message, at the error level, with the
// same attributes.
func TestReportOutside(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)

	func() {
		defer func() {
			panicguard.ReportOutside(logctx.With(t.Context(), logger), "main", recover())
		}()

		panic("boom")
	}()

	entries := logs.All()
	require.Len(t, entries, 1)
	assert.Equal(t, panicguard.MessageOutside, entries[0].Message)
	assert.Equal(t, slog.LevelError, entries[0].Level)
	assert.Equal(t, "main", entries[0].ContextMap()["work"])
	assert.Equal(t, "boom", entries[0].ContextMap()["panic"])
}
