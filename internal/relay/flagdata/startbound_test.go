package flagdata_test

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// rejectedStart is what a start that the bound cut does, when the generation of the cut pass cannot be built.
type rejectedStart struct {
	// expected makes the consumer wait for one source
	expected bool
	// applied is a pass before the bound that is applied and leaves the source waited for
	applied bool
	// unread is a cut pass that could not list the source
	unread    bool
	passFirst bool
	// noPass gives the start up with no pass at all: only what the source sent is there
	noPass  bool
	stopped bool
	// early gives the pass before the start bound and reads the status before the bound is over
	early bool
}

// rejectedOutcome is what an operator sees of it.
type rejectedOutcome struct {
	ready       bool
	timedOut    bool
	startFailed int32
	// lines counts the log records of the start timeout
	lines int
}

// A first pull that the start deadline cut or ended says so, whichever of the timer of the bound and the pass of the
// read that the deadline cut the run handles first.
func TestConsumer_Run_StartTimedOutInBothOrders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		passFirst         bool
		stopped           bool // the pass is handled by a run that was stopped
		wantReady         bool
		wantStartTimedOut bool
	}{
		{name: "the timer of the bound first", wantReady: true, wantStartTimedOut: true},
		{name: "the pass of the cut read first", passFirst: true, wantReady: true, wantStartTimedOut: true},
		{name: "a stopped run records no start timeout", stopped: true, wantReady: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cons := flagdata.New(&flagdata.Config{
					Applier:       &recorder{},
					Now:           newFakeClock().Now,
					StartDeadline: time.Now().Add(startBound),
				})
				events := make(chan flagsource.Event, 1)

				if tt.stopped {
					time.Sleep(startBound)

					ctx, cancel := context.WithCancel(t.Context())
					cancel()

					event := pass()
					cons.Handle(ctx, &event)

					status := cons.Status()
					assert.Equal(t, tt.wantReady, status.Ready)
					assert.Equal(t, tt.wantStartTimedOut, status.StartTimedOut)

					return
				}

				if tt.passFirst {
					events <- pass()
				}

				time.Sleep(startBound) // the deadline passes

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)

				go func() { done <- cons.Run(ctx, events) }()

				if !tt.passFirst {
					synctest.Wait()

					events <- pass()
				}

				synctest.Wait()

				status := cons.Status()

				cancel()
				require.NoError(t, <-done)

				assert.Equal(t, tt.wantReady, status.Ready)
				assert.Equal(t, tt.wantStartTimedOut, status.StartTimedOut)
			})
		})
	}
}

// With the real polling source and a store that never answers, a relay that can be ready at the bound says that the
// start timed out, whatever the scheduler does: the cut read and the timer of the bound are due at the same instant, so
// each row runs many times.
func TestStartup_ReadyAtTheBoundSaysStartTimedOut(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// restored seeds the consumer with what an earlier run read, so its source need not answer
		restored          bool
		wantReady         bool
		wantStartTimedOut bool
		wantStartFailed   int32
	}{
		{name: "a flags block alone: no source is waited for", wantReady: true, wantStartTimedOut: true},
		{name: "a source restored from the cache directory", restored: true, wantReady: true, wantStartTimedOut: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				var restored []*flagdata.Restored

				if tt.restored {
					healthy := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
					first := startUp(t, map[string]*heldStore{connA: healthy},
						[]polling.SourceSpec{placeOf(connA, dirSets)})
					first.stop()

					require.NotEmpty(t, first.written)

					restored = []*flagdata.Restored{restoredOf(first.written[len(first.written)-1])}
				}

				for range 100 {
					hung := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
					hung.delay.Store(int64(time.Hour))

					rig := startHung(t, hung, tt.restored, restored)

					time.Sleep(startBound)
					synctest.Wait()

					status := rig.cons.Status()
					rig.stop()

					require.Equal(t, tt.wantReady, status.Ready)
					require.Equal(t, tt.wantStartTimedOut, status.StartTimedOut)
					require.Equal(t, tt.wantStartFailed, rig.startFailed.Load())
				}
			})
		})
	}
}

// sendAhead sends the cut pass before the run when the row says so, and lets the deadline pass unless the row reads the
// status before it.
func sendAhead(events chan<- flagsource.Event, play rejectedStart, cut *flagsource.Event) {
	if play.passFirst || play.stopped || play.early {
		events <- *cut
	}

	if !play.early {
		time.Sleep(startBound) // the deadline passes
	}
}

// runRejectedStart plays the start on a consumer that refuses every generation with a flag set in it, inside a synctest
// bubble.
func runRejectedStart(t *testing.T, play rejectedStart) rejectedOutcome {
	t.Helper()

	scope := flagsource.Scope{Connection: connSrc}
	logs := &logRecords{}

	var startFailed atomic.Int32

	conf := &flagdata.Config{
		Applier:       &recorder{},
		Now:           newFakeClock().Now,
		Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
		StartDeadline: time.Now().Add(startBound),
		OnStartFailed: func(context.Context, error) { startFailed.Add(1) },
		// the flag set document and its flag file are two objects: every generation with them is refused
		MaxObjects: 1,
	}

	if play.expected {
		conf.Expected = []flagsource.Scope{scope}
	}

	cons := flagdata.New(conf)
	events := make(chan flagsource.Event, 3)

	if play.applied {
		// no flag set yet: this pass is applied, and the source is still waited for
		first := pass()
		first.Waiting = []flagsource.Scope{scope}
		first.Incomplete = []flagsource.Incomplete{{Scope: scope}}

		events <- first
	}

	events <- setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})

	cut := pass(setOne)
	if play.unread {
		cut.Incomplete = []flagsource.Incomplete{{Scope: scope, Reason: flagsource.ReasonTimeout}}
	}

	sendAhead(events, play, &cut)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var status flagdata.Status

	if play.stopped {
		cancel()

		for len(events) > 0 {
			event := <-events
			cons.Handle(ctx, &event)
		}

		status = cons.Status()
	} else {
		done := make(chan error, 1)

		go func() { done <- cons.Run(ctx, events) }()

		synctest.Wait()

		if !play.passFirst && !play.noPass && !play.early {
			events <- cut

			synctest.Wait()
		}

		status = cons.Status()

		cancel()
		require.NoError(t, <-done)
	}

	assert.Positive(t, status.Failures, "the generation was refused")

	var signalled bool

	select {
	case <-cons.Ready():
		signalled = true
	default:
	}

	assert.Equal(t, status.Ready, signalled, "the status and the ready signal agree")

	return rejectedOutcome{
		ready: status.Ready, timedOut: status.StartTimedOut, startFailed: startFailed.Load(),
		lines: strings.Count(logs.String(), "the start timeout is over"),
	}
}

// The start deadline cuts a pass and the pass is then rejected as a whole. The status, which is what /info and the
// readiness read, and the log line of the start say the same in both orders: the bound ended the wait, and the relay is
// not ready only while an expected source was never read.
func TestConsumer_Run_StartTimedOutWithARejectedPass(t *testing.T) {
	t.Parallel()

	atBound := rejectedOutcome{ready: true, timedOut: true}
	neverRead := rejectedOutcome{timedOut: true, startFailed: 1, lines: 1}

	tests := []struct {
		name string
		play rejectedStart
		want rejectedOutcome
	}{
		{name: "a pass rejected before the bound", play: rejectedStart{early: true}},
		{name: "no source waited for, the timer first", want: atBound},
		{name: "no source waited for, the rejected pass first", play: rejectedStart{passFirst: true}, want: atBound},
		{
			name: "the rejected pass reads the source",
			play: rejectedStart{expected: true, passFirst: true},
			want: atBound,
		},
		{
			name: "after an applied pass, the rejected pass reads the source",
			play: rejectedStart{expected: true, applied: true, passFirst: true},
			want: atBound,
		},
		{
			name: "the rejected pass does not read the source",
			play: rejectedStart{expected: true, unread: true, passFirst: true},
			want: neverRead,
		},
		{
			name: "the timer with no pass at all, the source never read",
			play: rejectedStart{expected: true, noPass: true},
			want: neverRead,
		},
		{name: "a stopped run records no start timeout", play: rejectedStart{stopped: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				assert.Equal(t, tt.want, runRejectedStart(t, tt.play))
			})
		})
	}
}
