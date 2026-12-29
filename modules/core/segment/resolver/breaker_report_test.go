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
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// lineBuffer is a log sink that the goroutine of the shared call writes to.
type lineBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// panickingObserver panics in the methods that it is told to.
type panickingObserver struct {
	*resolver.Counters

	onBreaker, onFailure bool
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

// An observer, or a [resolver.Options.LineContext], that panics when a registration lets the probe of a breaker
// through takes nothing with it: the call is sent, its segment answers afterwards and its place of the limit of the
// connection is free again.
func TestObserverPanicKeepsNoPlace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		work      string
		panicsOn  resolver.BreakerState
		wantState segment.State
		inContext bool
	}{
		{
			name: "the observer, as the probe is let through", work: "segment breaker observer",
			panicsOn: resolver.BreakerHalfOpen, wantState: segment.Member,
		},
		{
			name: "the context of the line, as the probe is let through", work: "segment line context",
			inContext: true, wantState: segment.Member,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				elapsed atomic.Int64
				lines   lineBuffer
				armed   atomic.Bool
			)

			logger := slog.New(slog.NewTextHandler(&lines, nil))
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
				LineContext: func(ctx context.Context) context.Context {
					if armed.CompareAndSwap(true, false) {
						panic("line context")
					}

					return logctx.With(ctx, logger)
				},
			})
			ctx := logctx.With(t.Context(), logger)
			beta := []segment.Lookup{lk(segBeta, idAlice)}
			gamma := []segment.Lookup{lk(segGamma, idAlice)}

			require.ErrorIs(t, res.Contains(t.Context(), beta), errStore)
			elapsed.Add(int64(time.Second))
			armed.Store(tt.inContext)
			require.ErrorIs(t, res.Contains(ctx, beta), errStore, "the probe")
			require.ErrorIs(t, res.Contains(t.Context(), beta), resolver.ErrCircuitOpen)

			require.ErrorIs(t, res.Contains(t.Context(), gamma), tt.wantErr)
			assert.Equal(t, tt.wantState, gamma[0].State)
			assert.Contains(t, lines.String(), panicguard.Message)
			assert.Contains(t, lines.String(), `work="`+tt.work+`"`)
		})
	}
}

// ObserveStoreFailure panics when the observer is told to.
func (o *panickingObserver) ObserveStoreFailure() {
	if o.onFailure {
		panic("observer")
	}
}

// ObserveBreaker panics when the observer is told to.
func (o *panickingObserver) ObserveBreaker(resolver.BreakerEvent) {
	if o.onBreaker {
		panic("observer")
	}
}

// An observer, or a [resolver.Options.LineContext], that panics when an overdue call is told, on the goroutine of the
// deadline, does not end the process: the panic is logged, the breaker has its failure, and the place of the call and
// every lock are free once the store returns.
func TestObserverPanicOnOverdueCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		work      string
		onBreaker bool
		onFailure bool
		inContext bool
	}{
		{name: "the context of the line", work: "segment line context", inContext: true},
		{name: "told of the breaker", work: "segment breaker observer", onBreaker: true},
		{name: "told of the failure", work: "segment store failure observer", onFailure: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var (
					lines lineBuffer
					armed atomic.Bool
				)

				armed.Store(tt.inContext)

				logger := slog.New(slog.NewTextHandler(&lines, nil))
				store := &fakeStore{
					data: members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}}),
					gate: make(chan struct{}),
					deaf: true,
				}
				res := newResolver(t, store, &resolver.Options{
					Gate:        resolver.NewGate("audiences", 1),
					CallTimeout: time.Second,
					Observer: &panickingObserver{
						Counters: &resolver.Counters{}, onBreaker: tt.onBreaker, onFailure: tt.onFailure,
					},
					Default: resolver.SegmentOptions{BreakerFailures: 1, NoCache: true},
					LineContext: func(ctx context.Context) context.Context {
						if armed.CompareAndSwap(true, false) {
							panic("line context")
						}

						return logctx.With(ctx, logger)
					},
				})

				ctx := logctx.With(context.Background(), logger)
				require.Error(t, res.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}))
				synctest.Wait() // the deadline of the call has been dealt with

				assert.Equal(t, resolver.BreakerOpen, res.Status().Segments[segBeta].Breaker)
				assert.Contains(t, lines.String(), panicguard.Message)
				assert.Contains(t, lines.String(), `work="`+tt.work+`"`)
				assert.NotContains(t, lines.String(), idAlice)

				close(store.gate) // the store returns at last
				synctest.Wait()

				assert.Zero(t, res.Status().Overdue)

				gamma := []segment.Lookup{lk(segGamma, idAlice)}
				require.NoError(t, res.Contains(context.Background(), gamma))
				assert.Equal(t, segment.Member, gamma[0].State)
			})
		})
	}
}
