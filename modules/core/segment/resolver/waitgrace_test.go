package resolver_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

const (
	segHealthy = "healthy"
	segHung    = "hung"
)

// partialDeadlineStore answers segHealthy immediately as a member, waits until its context deadline expires (or until
// delay elapses when deaf is true) for segHung, and returns a deadline error.
type partialDeadlineStore struct {
	segment.NoCapabilities

	delay time.Duration
	deaf  bool

	mu    sync.Mutex
	calls int
}

func (s *partialDeadlineStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()

	hasHung := false

	for i := range lookups {
		switch lookups[i].Segment {
		case segHealthy:
			lookups[i].State = segment.Member
		case segHung:
			hasHung = true
		}
	}

	if !hasHung {
		return nil
	}

	if s.deaf {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()

		<-timer.C

		return fmt.Errorf("hung shard: %w", context.DeadlineExceeded)
	}

	<-ctx.Done()

	return fmt.Errorf("hung shard: %w", ctx.Err())
}

func (s *partialDeadlineStore) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.calls
}

// A store that answers one segment and returns only when its context deadline expires keeps the healthy segment's
// answer every time, never marks the call overdue, and isolates the hung segment behind its own breaker.
func TestResolver_Contains_KeepsHealthyAnswerWhenAnotherSegmentReturnsAtDeadline(t *testing.T) {
	t.Parallel()

	const callBound = 5 * time.Millisecond

	type partialDeadlineCase struct {
		name               string
		opts               resolver.Options
		runs               int
		wantHealthyReason  resolver.Reason
		wantHungBreaker    resolver.BreakerState
		wantHealthyBreaker resolver.BreakerState
	}

	tests := []partialDeadlineCase{
		{
			name: "200 lookups at deadline with no breaker",
			runs: 200,
			opts: resolver.Options{
				CallTimeout: callBound,
				MaxOverdue:  resolver.DefaultMaxOverdue,
				Default:     resolver.SegmentOptions{NoCache: true, NoBreaker: true},
			},
			wantHealthyReason:  resolver.ReasonNone,
			wantHungBreaker:    resolver.BreakerClosed,
			wantHealthyBreaker: resolver.BreakerClosed,
		},
		{
			name: "default maxOverdue and breakers isolate the hung segment",
			runs: 20,
			opts: resolver.Options{
				CallTimeout: callBound,
				MaxOverdue:  resolver.DefaultMaxOverdue,
				Default: resolver.SegmentOptions{
					NoCache:         true,
					BreakerFailures: 2,
					BreakerCooldown: time.Minute,
				},
			},
			wantHealthyReason:  resolver.ReasonNone,
			wantHungBreaker:    resolver.BreakerOpen,
			wantHealthyBreaker: resolver.BreakerClosed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runPartialDeadlineCase(
				t,
				&tt.opts,
				tt.runs,
				tt.wantHealthyReason,
				tt.wantHealthyBreaker,
				tt.wantHungBreaker,
			)
		})
	}
}

func runPartialDeadlineCase(
	t *testing.T,
	baseOpts *resolver.Options,
	runs int,
	wantHealthyReason resolver.Reason,
	wantHealthyBreaker, wantHungBreaker resolver.BreakerState,
) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		rec := &segRecorder{}
		opts := *baseOpts
		opts.Observer = rec

		store := &partialDeadlineStore{}
		res := newResolver(t, store, &opts)

		healthyOK := 0
		hungUnknown := 0

		for i := range runs {
			id := "user-" + strconv.Itoa(i)
			lookups := []segment.Lookup{lk(segHealthy, id), lk(segHung, id)}
			err := res.Contains(context.Background(), lookups)

			if lookups[0].State == segment.Member {
				healthyOK++
			}

			if lookups[1].State == segment.Unknown {
				hungUnknown++
			}

			assertPartialDeadlineErr(t, err, wantHungBreaker == resolver.BreakerClosed)
		}

		healthyReasons, hungTimeouts := countSegmentReasons(rec, wantHealthyReason)

		assert.Equal(t, runs, healthyOK, "healthy answer kept every time")
		assert.Equal(t, runs, hungUnknown, "hung segment stays unknown")
		assert.Equal(t, runs, healthyReasons, "healthy segment has expected reason")

		wantHungTimeouts := runs
		if wantHungBreaker == resolver.BreakerOpen {
			wantHungTimeouts = 2
		}

		assert.Equal(t, wantHungTimeouts, hungTimeouts, "hung segment timeout count")

		status := res.Status()
		assert.Equal(t, 0, status.Overdue)
		assert.Equal(t, wantHealthyBreaker, status.Segments[segHealthy].Breaker)
		assert.Zero(t, status.Segments[segHealthy].Failures)
		assert.Equal(t, wantHungBreaker, status.Segments[segHung].Breaker)
	})
}

func assertPartialDeadlineErr(t *testing.T, err error, expectDeadline bool) {
	t.Helper()

	if expectDeadline {
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}

	if err != nil {
		require.NotErrorIs(t, err, resolver.ErrWaiting)
		require.NotErrorIs(t, err, resolver.ErrOverdue)
	}
}

func countSegmentReasons(rec *segRecorder, wantHealthyReason resolver.Reason) (int, int) {
	_, segs := rec.observed()
	healthyReasons := 0
	hungTimeouts := 0

	for _, seg := range segs {
		if seg.Segment == segHealthy && seg.Failure == wantHealthyReason {
			healthyReasons++
		}

		if seg.Segment == segHung && seg.Failure == resolver.ReasonTimeout {
			hungTimeouts++
		}
	}

	return healthyReasons, hungTimeouts
}

// Wait grace lets a store finishing just past CallTimeout deliver partial answers without tripping overdue, while a
// store returning past CallTimeout + DefaultWaitGrace still times out as ErrWaiting and counts as overdue.
func TestResolver_Contains_WaitGraceBoundsLateStores(t *testing.T) {
	t.Parallel()

	const callTimeout = 10 * time.Millisecond

	tests := []struct {
		wantErr     error
		wantNotErr  error
		name        string
		delay       time.Duration
		wantWaited  time.Duration
		wantOverdue int
		wantCached  int
		wantHealthy segment.State
		wantHung    segment.State
	}{
		{
			name:        "store returns inside wait grace",
			delay:       callTimeout + resolver.DefaultWaitGrace/2,
			wantHealthy: segment.Member,
			wantHung:    segment.Unknown,
			wantErr:     context.DeadlineExceeded,
			wantNotErr:  resolver.ErrWaiting,
			wantWaited:  callTimeout + resolver.DefaultWaitGrace/2,
			wantOverdue: 0,
			wantCached:  1,
		},
		{
			name:        "store returns past wait grace",
			delay:       callTimeout + resolver.DefaultWaitGrace + time.Millisecond,
			wantHealthy: segment.Unknown,
			wantHung:    segment.Unknown,
			wantErr:     resolver.ErrWaiting,
			wantWaited:  callTimeout + resolver.DefaultWaitGrace,
			wantOverdue: 1,
			wantCached:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				store := &partialDeadlineStore{delay: tt.delay, deaf: true}
				res := newResolver(t, store, &resolver.Options{
					CallTimeout: callTimeout,
					Default:     resolver.SegmentOptions{NoBreaker: true},
				})

				lookups := []segment.Lookup{lk(segHealthy, idAlice), lk(segHung, idAlice)}
				started := time.Now()
				err := res.Contains(context.Background(), lookups)
				waited := time.Since(started)

				require.ErrorIs(t, err, tt.wantErr)

				if tt.wantNotErr != nil {
					require.NotErrorIs(t, err, tt.wantNotErr)
				}

				if tt.wantOverdue > 0 {
					synctest.Wait()
				}

				assert.Equal(t, tt.wantWaited, waited)
				assert.Equal(t, tt.wantHealthy, lookups[0].State)
				assert.Equal(t, tt.wantHung, lookups[1].State)
				assert.Equal(t, tt.wantOverdue, res.Status().Overdue)

				if tt.wantOverdue > 0 {
					time.Sleep(tt.delay - waited + time.Millisecond)
					synctest.Wait()
					assert.Equal(t, 0, res.Status().Overdue)
				}

				assert.Equal(t, tt.wantCached, res.Status().Segments[segHealthy].Entries)
			})
		})
	}
}

// A caller that joins an in-flight lookup during the wait grace shares the finishing flight instead of detaching it,
// so both callers receive the healthy answer and the resolver caches it.
func TestResolver_Contains_JoinerDuringWaitGraceSharesFinishingFlight(t *testing.T) {
	t.Parallel()

	const callTimeout = 10 * time.Millisecond

	synctest.Test(t, func(t *testing.T) {
		store := &partialDeadlineStore{delay: callTimeout + resolver.DefaultWaitGrace/2, deaf: true}
		res := newResolver(t, store, &resolver.Options{
			CallTimeout: callTimeout,
			Default:     resolver.SegmentOptions{NoBreaker: true},
		})

		first := []segment.Lookup{lk(segHealthy, idAlice), lk(segHung, idAlice)}
		second := []segment.Lookup{lk(segHealthy, idAlice)}

		var (
			wg        sync.WaitGroup
			firstErr  error
			secondErr error
		)

		wg.Go(func() { firstErr = res.Contains(context.Background(), first) })
		synctest.Wait()

		time.Sleep(callTimeout + resolver.DefaultWaitGrace/4)
		wg.Go(func() { secondErr = res.Contains(context.Background(), second) })

		wg.Wait()
		synctest.Wait()

		require.ErrorIs(t, firstErr, context.DeadlineExceeded)
		require.NotErrorIs(t, firstErr, resolver.ErrWaiting)
		require.NoError(t, secondErr)
		assert.Equal(t, segment.Member, first[0].State)
		assert.Equal(t, segment.Unknown, first[1].State)
		assert.Equal(t, segment.Member, second[0].State)
		assert.Equal(t, 1, store.callCount())
		assert.Equal(t, uint64(1), res.Status().Segments[segHealthy].Joined)
		assert.Equal(t, 1, res.Status().Segments[segHealthy].Entries)
	})
}

// When a caller's context ends after the flight's wait deadline has already expired, Wait still reports the timeout
// alongside the caller cancellation.
func TestResolver_Contains_CallerGoneAfterWaitGraceReportsTimeout(t *testing.T) {
	t.Parallel()

	const callTimeout = 10 * time.Millisecond

	synctest.Test(t, func(t *testing.T) {
		store := betaStore()
		store.gate = gateFor(t)
		store.deaf = true

		res := newResolver(t, store, &resolver.Options{
			CallTimeout: callTimeout,
			MaxOverdue:  100,
			Default:     resolver.SegmentOptions{NoCache: true, NoBreaker: true},
		})

		sawBoth := false

		for i := range 64 {
			ctx, cancel := context.WithCancel(t.Context())
			lookups := []segment.Lookup{lk(segBeta, "id-"+strconv.Itoa(i))}

			flt, err := res.Begin(ctx, lookups)
			require.NoError(t, err)
			require.NotNil(t, flt)

			time.Sleep(callTimeout + resolver.DefaultWaitGrace + time.Millisecond)
			cancel()

			waitErr := flt.Wait(ctx)
			require.ErrorIs(t, waitErr, resolver.ErrWaiting)
			require.ErrorIs(t, waitErr, context.DeadlineExceeded)

			if errors.Is(waitErr, context.Canceled) && errors.Is(waitErr, context.DeadlineExceeded) {
				sawBoth = true
			}
		}

		store.Release()
		synctest.Wait()

		assert.True(t, sawBoth, "caller cancellation after wait deadline reported both canceled and deadline exceeded")
	})
}
