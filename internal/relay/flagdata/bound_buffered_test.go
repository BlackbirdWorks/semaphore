package flagdata_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// The start bound and the event that reads the last source are both ready: the run takes the events that wait in its
// channel first, so a start whose sources were all read is never failed. The select of the run is random, so each row
// runs many times (before the fix about half of the runs failed).
func TestConsumer_Run_BoundWithEventsWaiting(t *testing.T) {
	t.Parallel()

	one := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})

	tests := []struct {
		name       string
		events     []flagsource.Event
		wantFailed bool
		// stream sends the events again and again, one per second of fake time, and the check is made just after the bound
		stream bool
	}{
		{name: "the end of the pass that reads the place waits", events: []flagsource.Event{pass()}},
		{name: "a flag set file and the end of the pass wait", events: []flagsource.Event{one, pass(setOne)}},
		{
			name:       "the end of a pass that fails the place waits",
			events:     []flagsource.Event{endOfPass(nil, []flagsource.Scope{srcPlace()}, nil)},
			wantFailed: true,
		},
		{
			name: "an incomplete pass waits and a pass that reads the place waits behind it",
			events: []flagsource.Event{
				endOfPass(nil, []flagsource.Scope{srcPlace()}, nil), pass(),
			},
		},
		{
			name: "a pass that waits for the first look and a pass that reads the place wait behind it",
			events: []flagsource.Event{
				endOfPass(nil, nil, []flagsource.Scope{srcPlace()}), pass(),
			},
		},
		{
			name: "two incomplete passes wait",
			events: []flagsource.Event{
				endOfPass(
					nil,
					[]flagsource.Scope{srcPlace()},
					nil,
				),
				endOfPass(nil, nil, []flagsource.Scope{srcPlace()}),
			},
			wantFailed: true,
		},
		{name: "no source ever reports", wantFailed: true},
		{
			name:       "a steady stream of incomplete passes does not postpone the bound",
			events:     []flagsource.Event{endOfPass(nil, nil, []flagsource.Scope{srcPlace()})},
			wantFailed: true, stream: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.stream {
				runStream(t, tt.events)

				return
			}

			synctest.Test(t, func(t *testing.T) {
				for range 40 {
					var (
						mu     sync.Mutex
						failed int
					)

					cons := flagdata.New(&flagdata.Config{
						Applier:       &recorder{},
						Now:           newFakeClock().Now,
						StartDeadline: time.Now(),
						Expected:      []flagsource.Scope{srcPlace()},
						OnStartFailed: func(context.Context, error) {
							mu.Lock()
							defer mu.Unlock()

							failed++
						},
					})

					ctx, cancel := context.WithCancel(t.Context())
					events := make(chan flagsource.Event, len(tt.events))

					for i := range tt.events {
						events <- tt.events[i]
					}

					done := make(chan error, 1)

					go func() { done <- cons.Run(ctx, events) }()

					synctest.Wait()
					cancel()
					require.NoError(t, <-done)

					mu.Lock()
					assert.Equal(t, tt.wantFailed, failed > 0, "the start fails only when a place was not read")
					assert.LessOrEqual(t, failed, 1, "the owner is told once")
					mu.Unlock()
				}
			})
		})
	}
}

// The start error and its log line name at most ten failures, however many sources fail.
func TestConsumer_Run_StartErrorIsBounded(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const total = 14

		expected := make([]flagsource.Scope, 0, total)
		failed := make([]flagsource.Scope, 0, total)

		for i := range total {
			scope := flagsource.Scope{Connection: connSrc, Prefix: fmt.Sprintf("dir%02d/", i)}
			expected, failed = append(expected, scope), append(failed, scope)
		}

		var (
			mu      sync.Mutex
			failure error
		)

		cons := flagdata.New(&flagdata.Config{
			Applier:       &recorder{},
			Now:           newFakeClock().Now,
			StartDeadline: time.Now().Add(unreadBound),
			Expected:      expected,
			OnStartFailed: func(_ context.Context, err error) {
				mu.Lock()
				defer mu.Unlock()

				failure = err
			},
		})

		ctx, cancel := context.WithCancel(t.Context())
		events := make(chan flagsource.Event)
		done := make(chan error, 1)

		go func() { done <- cons.Run(ctx, events) }()

		events <- endOfPass(nil, failed, nil)

		time.Sleep(unreadBound)
		synctest.Wait()
		cancel()
		require.NoError(t, <-done)

		mu.Lock()
		defer mu.Unlock()

		var startErr *flagdata.StartError

		require.ErrorAs(t, failure, &startErr)
		assert.Len(t, startErr.Sources, 11, "ten sources and the count of the others")
		assert.Equal(t, "and 4 more", startErr.Sources[10])
		assert.Len(t, startErr.Details, 10)
	})
}

// runStream feeds the run an incomplete pass every second, from the start until well after the bound, and checks that
// the owner was told once just after the bound: a stream of events never holds the bound back.
func runStream(t *testing.T, events []flagsource.Event) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		var (
			mu     sync.Mutex
			failed int
		)

		cons := flagdata.New(&flagdata.Config{
			Applier:       &recorder{},
			Now:           newFakeClock().Now,
			StartDeadline: time.Now().Add(unreadBound),
			Expected:      []flagsource.Scope{srcPlace()},
			OnStartFailed: func(context.Context, error) {
				mu.Lock()
				defer mu.Unlock()

				failed++
			},
		})

		ctx, cancel := context.WithCancel(t.Context())
		feed := make(chan flagsource.Event)
		done := make(chan error, 1)

		go func() { done <- cons.Run(ctx, feed) }()

		sent := make(chan struct{})

		go func() {
			defer close(sent)

			for ctx.Err() == nil {
				for i := range events {
					select {
					case feed <- events[i]:
					case <-ctx.Done():
						return
					}
				}

				time.Sleep(time.Second)
			}
		}()

		time.Sleep(unreadBound + 2*time.Second)
		synctest.Wait()

		mu.Lock()
		assert.Equal(t, 1, failed, "the owner is told once, at the bound, with the stream still running")
		mu.Unlock()

		cancel()
		require.NoError(t, <-done)
		<-sent
	})
}
