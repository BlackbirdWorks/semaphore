package resolver_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// lineBuffer is a log sink that the goroutine of the shared call writes to.
type lineBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *lineBuffer) Write(chunk []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n, err := b.buf.Write(chunk)
	if err != nil {
		return n, fmt.Errorf("write a line: %w", err)
	}

	return n, nil
}

func (b *lineBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// A breaker writes one warning when it opens and one information line when it closes, and a call that it refuses notes
// its state, what opened it and the failed calls in a row.
func TestRefusalNote_Refusal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fail      error
		name      string
		wantCause string
		want      resolver.BreakerRefusal
	}{
		{
			name: "the store answers with an error", fail: errStore, wantCause: "store",
			want: resolver.BreakerRefusal{State: resolver.BreakerOpen, Failures: 2},
		},
		{
			name: "no answer in time", fail: os.ErrDeadlineExceeded, wantCause: "timeout",
			want: resolver.BreakerRefusal{State: resolver.BreakerOpen, Failures: 2, TimedOut: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				lines   lineBuffer
				elapsed atomic.Int64
				note    resolver.RefusalNote
			)

			store := betaStore()
			store.fail = tt.fail
			res := newResolver(t, store, &resolver.Options{
				Connection: "audiences",
				Now:        func() time.Time { return time.Unix(0, elapsed.Load()).UTC() },
				Default:    resolver.SegmentOptions{BreakerFailures: 2, BreakerCooldown: time.Second, NoCache: true},
			})
			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&lines, nil)))
			ask := func(ctx context.Context) error {
				return res.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			}

			require.Error(t, ask(ctx))
			require.Error(t, ask(ctx))

			_, noted := note.Refusal()
			require.False(t, noted)

			require.ErrorIs(t, ask(resolver.WithRefusalNote(ctx, &note)), resolver.ErrCircuitOpen)

			got, noted := note.Refusal()
			require.True(t, noted)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantCause, got.Cause())
			assert.Contains(t, lines.String(), "level=WARN msg=\"the circuit breaker of a segment opened")
			assert.Contains(t, lines.String(), "segment=beta connection=audiences cause="+tt.wantCause+
				" consecutive_failures=2 cooldown=1s")
			assert.NotContains(t, lines.String(), "closed")

			store.fail = nil

			elapsed.Store(int64(3 * time.Second))
			require.NoError(t, ask(ctx))

			assert.Contains(t, lines.String(), "level=INFO msg=\"the circuit breaker of a segment closed")
			assert.Contains(t, lines.String(), "segment=beta connection=audiences open_for=3s")
		})
	}
}
