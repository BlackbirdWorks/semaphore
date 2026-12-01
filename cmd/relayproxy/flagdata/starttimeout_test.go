package flagdata_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

// downScope is the source that is down in these tests.
func downScope() flagsource.Scope {
	return flagsource.Scope{Connection: "bucket-down", Prefix: dirSets}
}

// passWithout is the end of a pass that could not list the source of downScope.
func passWithout(keys ...string) flagsource.Event {
	event := pass(keys...)
	event.Incomplete = []flagsource.Incomplete{
		{Scope: downScope(), Reason: flagsource.ReasonUnavailable, Detail: textDown},
	}

	return event
}

func newTimeoutRig(t *testing.T, timeout time.Duration) (*rig, *bytes.Buffer) {
	t.Helper()

	rec := &recorder{}
	clk := newFakeClock()
	logs := &bytes.Buffer{}

	return &rig{
		cons: flagdata.New(&flagdata.Config{
			Applier:      rec,
			Now:          clk.Now,
			StartTimeout: timeout,
			Expected:     []flagsource.Scope{downScope()},
			Logger:       slog.New(slog.NewJSONHandler(logs, nil)),
		}),
		rec: rec, clk: clk,
	}, logs
}

// A source that never completes keeps a new relay out for ever, unless startTimeout is set: then the relay is ready
// with the sources that were listed, names the one that was not, and says so once in the log.
func TestConsumer_StartTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		timeout     time.Duration
		advance     time.Duration
		wantFlagSet int
		wantReady   bool
		wantTimeout bool
	}{
		{name: "no timeout: waits for ever", advance: 1000 * time.Hour, wantReady: false},
		{name: "a timeout that has not passed", timeout: 5 * time.Minute, advance: time.Minute, wantReady: false},
		{
			name: "a timeout that has passed", timeout: 5 * time.Minute, advance: 5 * time.Minute, wantReady: true,
			wantFlagSet: 1, wantTimeout: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newTimeoutRig(t, tt.timeout)

			assert.Equal(t, []string{downScope().String()}, rig.cons.Status().Waiting, "before the first look")

			one := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})

			rig.feed(one, passWithout(setOne))
			assert.False(t, rig.cons.Status().Ready, "the first look is inside every timeout")
			assert.Equal(t, []string{downScope().String()}, rig.cons.Status().Waiting)

			rig.clk.Advance(tt.advance)
			rig.feed(passWithout(setOne))

			status := rig.cons.Status()
			assert.Equal(t, tt.wantReady, status.Ready)
			assert.Equal(t, tt.wantFlagSet, status.FlagSets)
			assert.Equal(t, tt.wantTimeout, status.StartTimedOut)
			assert.Len(t, status.Incomplete, 1, "the source that was not listed stays named")

			if tt.wantReady {
				assert.Empty(t, status.Waiting)
				assert.Equal(t, 1, strings.Count(logs.String(), "the start timeout is over"))

				// a later look logs nothing more, and the source that comes back is served at once
				rig.feed(pass(setOne))
				assert.False(t, rig.cons.Status().StartTimedOut)
				assert.Equal(t, 1, strings.Count(logs.String(), "the start timeout is over"))
			} else {
				assert.Equal(t, []string{downScope().String()}, status.Waiting)
			}
		})
	}
}

// The wait ends by itself when no look ends at all: the timer of the consumer, not an event, makes the relay ready.
func TestConsumer_Run_StartTimeoutEndsTheWait(t *testing.T) {
	t.Parallel()

	rig, _ := newTimeoutRig(t, time.Millisecond)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	events := make(chan flagsource.Event)
	done := make(chan error, 1)

	go func() { done <- rig.cons.Run(ctx, events) }()

	select {
	case <-rig.cons.Ready():
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the start timeout did not make the relay ready")
	}

	status := rig.cons.Status()
	assert.True(t, status.Ready)
	assert.True(t, status.StartTimedOut)
	assert.Equal(t, 0, status.FlagSets)

	cancel()
	require.NoError(t, <-done)
}
