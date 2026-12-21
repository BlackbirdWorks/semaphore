package stream_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// stamped is a state with the stamp of the steps that have taken effect.
func stamped(stamp string) stream.State {
	return func() (stream.ConfigIdentity, error) {
		return stream.ConfigIdentity{ETag: etagB, Stamp: stamp, Snapshot: 6}, nil
	}
}

// A scheduled step changes what the flag set serves and not its ETag. The id of its event is the ETag and the stamp, so
// that a client that holds the id of the configuration is told of the step, one that holds the id of the step is not
// told of it again, and one that reconnects after the step with an old id is told at once.
func TestSSEService_ScheduleEventHasItsOwnID(t *testing.T) {
	t.Parallel()

	const (
		stepOne = etagB + "~s1"
		stepTwo = etagB + "~s2"
	)

	step := func(stamp string) stream.ConfigIdentity {
		return stream.ConfigIdentity{ETag: etagB, Stamp: stamp, Snapshot: 6}
	}

	tests := []struct {
		name  string
		state stream.State
		// lastID is the Last-Event-ID of the client
		lastID string
		// catchUp is what the client is told at once
		catchUp []string
		// live are the events broadcast after it connected, by stamp, and want what it reads of them
		live []string
		want []string
	}{
		{
			name: "a client with the id of the configuration is told of the step", lastID: etagB,
			state: stamped(""), live: []string{"s1"}, want: []string{stepOne},
		},
		{
			name: "a client with the id of the step is not told of it again", lastID: stepOne,
			state: stamped("s1"), live: []string{"s1", "s2"}, want: []string{stepTwo},
		},
		{
			name:   "a client that reconnects after the step with the id of the configuration is told at once",
			lastID: etagB, state: stamped("s1"), catchUp: []string{stepOne}, live: []string{"s1"},
		},
		{
			// the state names the latest date that passed: one catch-up, whatever the number of steps it missed
			name: "a client that missed two steps is told once, with the latest id", lastID: etagB,
			state: stamped("s2"), catchUp: []string{stepTwo}, live: []string{"s2"},
		},
		{
			name: "a client with no id is told of the step", state: stamped(""), live: []string{"s1"},
			want: []string{stepOne},
		},
		{
			name: "a configuration with no step has the id of its ETag", lastID: etagB, state: stamped(""),
			live: []string{""}, want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewSSEBroker()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				client := bubbleClient(t, svc, resumeStream, tt.state, tt.lastID)
				assert.ElementsMatch(t, tt.catchUp, client.ids())

				for _, stamp := range tt.live {
					require.NoError(t, svc.BroadcastConfigChange(resumeStream, step(stamp)))
					synctest.Wait()
				}

				assert.Equal(t, tt.want, nilIfEmpty(client.ids()))
			})
		})
	}
}
