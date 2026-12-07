package semaphore_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// switchReaders is a lookup of readers that is changed while the handler runs.
type switchReaders struct {
	current atomic.Pointer[usageReaders]
}

func (s *switchReaders) UsageKind(name string) string { return s.current.Load().UsageKind(name) }

func (s *switchReaders) UsageReader(ctx context.Context, name string) (*usage.Client, string, error) {
	return s.current.Load().UsageReader(ctx, name)
}

// A store that keeps failing is logged when it starts to fail and when it answers again, not once for each request.
func TestUsageRead_FailureIsLoggedOnStateChange(t *testing.T) {
	t.Parallel()

	_, reader := usageStore(t)

	var out bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&out, nil)))
	readers := &switchReaders{}
	readers.current.Store(&usageReaders{err: usage.ErrStore})
	client := semaphore.NewUsageRead(readers, usageFlags{}, usageNow)

	for range 3 {
		_, err := client.Last(ctx, &semaphore.UsageLastInput{FlagSet: usageSet})
		require.Error(t, err)

		code, _ := httpErrorOf(t, err)
		assert.Equal(t, 503, code, "every request still gets its 503")
	}

	assert.Equal(t, 1, strings.Count(out.String(), "the usage store did not answer"), "one WARN for three failures")

	readers.current.Store(&usageReaders{reader: reader})

	for range 2 {
		_, err := client.Last(ctx, &semaphore.UsageLastInput{FlagSet: usageSet})
		require.NoError(t, err)
	}

	assert.Equal(t, 1, strings.Count(out.String(), "the usage store answers again"), "one INFO at the recovery")
	assert.Equal(t, 1, strings.Count(out.String(), "did not answer"))
}

// A client that cancelled its request is not a store failure: no line, and not a 503.
func TestUsageRead_ClientCancelIsNoStoreFailure(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	ctx, cancel := context.WithCancel(logctx.With(t.Context(), slog.New(slog.NewTextHandler(&out, nil))))
	cancel()

	client := semaphore.NewUsageRead(usageReaders{err: context.Canceled}, usageFlags{}, usageNow)
	_, err := client.Last(ctx, &semaphore.UsageLastInput{FlagSet: usageSet})
	require.Error(t, err)

	code, _ := httpErrorOf(t, err)
	assert.Equal(t, 499, code)
	assert.Empty(t, out.String(), "the store did not fail")
}

// A window that lies wholly before what the store keeps is answered without asking the store: it says nothing of the
// store's health, so it neither clears a failure nor logs a recovery. The first real answer does.
func TestUsageRead_EmptyWindowDoesNotClearFailure(t *testing.T) {
	t.Parallel()

	_, reader := usageStore(t)

	var out bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&out, nil)))
	readers := &switchReaders{}
	readers.current.Store(&usageReaders{err: usage.ErrStore})
	client := semaphore.NewUsageRead(readers, usageFlags{}, usageNow)

	_, err := client.Last(ctx, &semaphore.UsageLastInput{FlagSet: usageSet})
	require.Error(t, err)

	readers.current.Store(&usageReaders{reader: reader})

	old := semaphore.UsageWindow{From: "1970-01-01T00:00:00Z", To: "1970-01-02T00:00:00Z"}
	got, err := client.Totals(ctx, &semaphore.UsageTotalsInput{UsageWindow: old, FlagSet: usageSet})
	require.NoError(t, err)
	assert.True(t, got.Body.Partial, "the window was cut to nothing")
	assert.Empty(t, got.Body.Counts)
	assert.Zero(t, strings.Count(out.String(), "answers again"), "no store answered")

	_, err = client.Last(ctx, &semaphore.UsageLastInput{FlagSet: usageSet})
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(out.String(), "the usage store answers again"), "the real answer logs it")
}
