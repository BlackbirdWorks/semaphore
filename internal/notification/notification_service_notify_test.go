package notification_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

var (
	errBoom = errors.New("boom")
)

func TestNotificationServiceNotify(t *testing.T) {
	t.Parallel()

	yoFlags := func() map[string]flagdef.Flag {
		return map[string]flagdef.Flag{"yo": &flagdef.InternalFlag{Version: new("1.0")}}
	}
	yoNew := map[string]flagdef.Flag{"yo-new": &flagdef.InternalFlag{Version: new("1.0")}}

	tests := []struct {
		notifierErr  error
		oldCache     map[string]flagdef.Flag
		newCache     map[string]flagdef.Flag
		name         string
		wantCalls    int32
		wantLogError bool
	}{
		{name: "a difference calls the notifier", oldCache: yoFlags(), newCache: yoNew, wantCalls: 1},
		{name: "no difference does not call the notifier", oldCache: yoFlags(), newCache: yoFlags(), wantCalls: 0},
		{name: "a notifier error is logged", oldCache: yoFlags(), newCache: yoNew, notifierErr: errBoom,
			wantCalls: 1, wantLogError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			mockNotifier := &notifierMock{err: tt.notifierErr}
			c := notification.NewDispatcher([]notifier.Notifier{mockNotifier})

			c.Notify(logctx.With(t.Context(), logger), tt.oldCache, tt.newCache)
			require.NoError(t, c.Close(t.Context())) // waits for the notifier goroutines

			assert.Equal(t, tt.wantCalls, mockNotifier.calls.Load())

			wantLogs := make([]string, 0, 1)

			if tt.wantLogError {
				wantLogs = append(wantLogs, "error while calling the notifier")
			}

			entries := logs.All()
			gotLogs := make([]string, 0, len(entries))

			for _, entry := range entries {
				gotLogs = append(gotLogs, entry.Message)
			}

			assert.Equal(t, wantLogs, gotLogs)
		})
	}
}

type notifierMock struct {
	err   error
	calls atomic.Int32
}

func (n *notifierMock) Notify(context.Context, notifier.DiffCache) error {
	n.calls.Add(1)

	return n.err
}

type panicNotifier struct{}

func (panicNotifier) Notify(context.Context, notifier.DiffCache) error { panic("the notifier panics") }

// A notifier that panics fails its own send: the other notifier is called, Close returns, and the next change is
// notified again.
func TestNotificationServiceNotify_NotifierPanic(t *testing.T) {
	t.Parallel()

	oldCache := map[string]flagdef.Flag{"yo": &flagdef.InternalFlag{Version: new("1.0")}}
	newCache := map[string]flagdef.Flag{"yo-new": &flagdef.InternalFlag{Version: new("1.0")}}
	good := &notifierMock{}
	c := notification.NewDispatcher([]notifier.Notifier{panicNotifier{}, good})
	logger := slog.New(slog.DiscardHandler)

	c.Notify(logctx.With(t.Context(), logger), oldCache, newCache)
	c.Notify(logctx.With(t.Context(), logger), newCache, oldCache)
	require.NoError(t, c.Close(t.Context()))

	assert.Equal(t, int32(2), good.calls.Load())
}
