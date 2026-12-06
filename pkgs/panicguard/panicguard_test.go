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

const typeString = "string"

func TestCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run       func()
		name      string
		wantPanic string
		wantLogs  int
		wantErr   bool
	}{
		{name: "no panic", run: func() {}},
		{name: "string", run: func() { panic("boom") }, wantErr: true, wantLogs: 1, wantPanic: typeString},
		{
			name: "error", run: func() { panic(errBad) }, wantErr: true, wantLogs: 1, wantPanic: "*errors.errorString",
		},
		{
			name: "custom type", run: func() { panic(custom{code: 7}) }, wantErr: true, wantLogs: 1,
			wantPanic: "panicguard_test.custom",
		},
		{
			name: "a long value is not logged", run: func() { panic(strings.Repeat("x", 5000)) }, wantErr: true,
			wantLogs: 1, wantPanic: typeString,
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

				assert.Equal(t, tt.wantPanic, fields["panicType"])
				assert.NotContains(t, fields, "panic", "the value of the panic is never logged")
				assert.NotContains(t, fmt.Sprint(fields["stack"]), "xxxx")
				assert.LessOrEqual(t, len(fmt.Sprint(fields["stack"])), 4100)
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
	assert.Equal(t, typeString, entries[0].ContextMap()["panicType"])
}

// panicHandler is a log handler that panics when it writes a record.
type panicHandler struct{ slog.Handler }

func (panicHandler) Enabled(context.Context, slog.Level) bool { return true }

func (panicHandler) Handle(context.Context, slog.Record) error { panic("handler") }

// A log handler that panics does not make the guard fail: the work's panic is still the returned error.
func TestCall_HandlerPanicDoesNotEscape(t *testing.T) {
	t.Parallel()

	ctx := logctx.With(t.Context(), slog.New(panicHandler{}))

	err := panicguard.Call(ctx, "work", func() { panic("boom") })
	require.ErrorIs(t, err, panicguard.ErrPanic)
}

// The stack of the record starts at the code that panicked, not in the guard.
func TestCall_StackSkipsTheGuard(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)

	_ = panicguard.Call(logctx.With(t.Context(), logger), "work", func() { panic("boom") })

	entries := logs.All()
	require.Len(t, entries, 1)
	assert.NotContains(t, fmt.Sprint(entries[0].ContextMap()["stack"]), "panicguard.stack")
}
