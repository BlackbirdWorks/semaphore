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

// changeObserver runs changed for each change of state of a breaker, before the line of the change is written.
type changeObserver struct {
	*resolver.Counters

	changed func(resolver.BreakerEvent)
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

func (o *changeObserver) ObserveBreaker(ev resolver.BreakerEvent) { o.changed(ev) }

// The line of an opening and of a closing tells of that change, whatever the breaker does before it is written.
func TestBreakerLinesTellTheirOwnChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
		// on is the state entered by the change whose line is checked
		on resolver.BreakerState
	}{
		{
			name: "opening, when the breaker has closed and opened again", on: resolver.BreakerOpen,
			want: "cause=timeout consecutive_failures=1",
		},
		{name: "closing, when the breaker has opened again", on: resolver.BreakerClosed, want: "open_for=2s"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				lines   lineBuffer
				elapsed atomic.Int64
				once    bool
				during  func()
			)

			store := betaStore()
			observer := &changeObserver{Counters: &resolver.Counters{}, changed: func(ev resolver.BreakerEvent) {
				if ev.To == tt.on && !once {
					once = true

					during()
				}
			}}
			res := newResolver(t, store, &resolver.Options{
				Observer: observer,
				Default:  resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Second, NoCache: true},
				Now:      func() time.Time { return time.Unix(0, elapsed.Load()).UTC() },
			})
			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&lines, nil)))
			ask := func(id string, fail error) {
				store.fail = fail
				// assert: the observer also asks from the goroutine of a call
				assert.ErrorIs(t, res.Contains(ctx, []segment.Lookup{lk(segBeta, id)}), fail)
			}
			probe := func() {
				elapsed.Add(int64(2 * time.Second))
				ask("probe", nil)
			}
			reopen := func() {
				elapsed.Add(int64(time.Second))
				ask("again", errStore)
			}

			if tt.on == resolver.BreakerOpen {
				during = func() { probe(); reopen() }

				ask(idAlice, context.DeadlineExceeded)
			} else {
				during = reopen

				ask(idAlice, context.DeadlineExceeded)
				probe()
			}

			assert.Contains(t, lines.String(), tt.want)
		})
	}
}

// An observer that panics when a registration lets the probe of a breaker through takes nothing with it: the call is
// sent, its segment answers afterwards and its place of the limit of the connection is free again.
func TestObserverPanicKeepsNoPlace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		panicsOn  resolver.BreakerState
		wantState segment.State
	}{
		{name: "the probe is let through", panicsOn: resolver.BreakerHalfOpen, wantState: segment.Member},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var elapsed atomic.Int64

			store := &fakeStore{
				data:         members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}}),
				failSegments: map[string]bool{segBeta: true},
			}
			res := newResolver(t, store, &resolver.Options{
				Gate: resolver.NewGate("audiences", 1),
				Now:  func() time.Time { return time.Unix(0, elapsed.Load()).UTC() },
				Observer: &changeObserver{Counters: &resolver.Counters{}, changed: func(ev resolver.BreakerEvent) {
					if ev.To == tt.panicsOn {
						panic("observer")
					}
				}},
				Default: resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Second, NoCache: true},
			})
			beta := []segment.Lookup{lk(segBeta, idAlice)}
			gamma := []segment.Lookup{lk(segGamma, idAlice)}

			require.ErrorIs(t, res.Contains(t.Context(), beta), errStore)
			elapsed.Add(int64(time.Second))
			require.ErrorIs(t, res.Contains(t.Context(), beta), errStore, "the probe")
			require.ErrorIs(t, res.Contains(t.Context(), beta), resolver.ErrCircuitOpen)

			require.ErrorIs(t, res.Contains(t.Context(), gamma), tt.wantErr)
			assert.Equal(t, tt.wantState, gamma[0].State)
		})
	}
}
