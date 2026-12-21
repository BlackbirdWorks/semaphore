package stream_test

import (
	"context"
	"math"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// unknownID is a Last-Event-ID that no state holds.
const unknownID = "zzz9"

// swapDuringRead is the state of a flag set that is read while swaps land: each of the changes is broadcast while the
// state is read (after the client subscribed, before the baseline is fixed), and the read returns the given state.
func swapDuringRead(
	t *testing.T, svc *stream.SSEBroker, changes []stream.ConfigIdentity, read stream.ConfigIdentity,
) stream.State {
	t.Helper()

	return func() (stream.ConfigIdentity, error) {
		for _, config := range changes {
			assert.NoError(t, svc.BroadcastConfigChange(resumeStream, config))
		}

		return read, nil
	}
}

// Whatever the moment a swap lands in, a client is told of every swap that is newer than the state it connected at, and
// of the swap of that state too when it may not have been told: the newest event is never lost. The only swap a client
// is not told of is the one that landed before it subscribed, which the state it reads holds.
func TestSSEServiceTellsTheClientOfTheNewestSwapWhateverTheMomentItLandsIn(t *testing.T) {
	t.Parallel()

	const ccc = "ccc3"

	tests := []struct {
		name string
		// during are the changes broadcast between the subscription and the baseline
		during []stream.ConfigIdentity
		// read is the state the baseline is read from
		read   stream.ConfigIdentity
		lastID string
		// want are the ids the client is told, in order
		want []string
	}{
		{
			name:   "swap between subscribe and baseline, no id",
			during: []stream.ConfigIdentity{change(etagB, 6)}, read: change(etagB, 6),
			want: []string{etagB},
		},
		{
			name:   "swap between subscribe and baseline, the id of the swap before",
			during: []stream.ConfigIdentity{change(etagB, 6)}, read: change(etagB, 6), lastID: etagA,
			want: []string{etagB},
		},
		{
			name:   "swap between subscribe and baseline, the id of that swap",
			during: []stream.ConfigIdentity{change(etagB, 6)}, read: change(etagB, 6), lastID: etagB,
			want: nil,
		},
		{
			name:   "swap after the state was read, no id",
			during: []stream.ConfigIdentity{change(etagB, 7)}, read: change(etagA, 6),
			want: []string{etagB},
		},
		{
			name:   "swap after the state was read, the id of the state",
			during: []stream.ConfigIdentity{change(etagB, 7)}, read: change(etagA, 6), lastID: etagA,
			want: []string{etagB},
		},
		{
			name:   "two swaps, the state read is the first, no id",
			during: []stream.ConfigIdentity{change(etagB, 6), change(ccc, 7)}, read: change(etagB, 6),
			want: []string{ccc},
		},
		{
			name:   "two swaps, the state read is the second, no id",
			during: []stream.ConfigIdentity{change(etagB, 6), change(ccc, 7)}, read: change(ccc, 7),
			want: []string{ccc},
		},
		{
			name:   "two swaps, the state read is the second, the id of the first",
			during: []stream.ConfigIdentity{change(etagB, 6), change(ccc, 7)}, read: change(ccc, 7), lastID: etagB,
			want: []string{ccc},
		},
		{
			name:   "two swaps, the state read is the second, the id of the second",
			during: []stream.ConfigIdentity{change(etagB, 6), change(ccc, 7)}, read: change(ccc, 7), lastID: ccc,
			want: nil,
		},
		{
			name:   "swap between subscribe and baseline, the state read is newer, no id",
			during: []stream.ConfigIdentity{change(etagB, 6)}, read: change(ccc, 7),
			want: nil,
		},
		{
			name:   "swap between subscribe and baseline, the state read is newer, an older id",
			during: []stream.ConfigIdentity{change(etagB, 6)}, read: change(ccc, 7), lastID: etagA,
			want: []string{ccc},
		},
		{
			name:   "no snapshots, a swap the state read does not hold, the id of the state",
			during: []stream.ConfigIdentity{{ETag: etagB}}, read: stream.ConfigIdentity{ETag: etagA}, lastID: etagA,
			want: []string{etagB},
		},
		{
			name:   "no snapshots, a swap the state read does not hold, no id",
			during: []stream.ConfigIdentity{{ETag: etagB}}, read: stream.ConfigIdentity{ETag: etagA},
			want: []string{etagB},
		},
		{
			name:   "no snapshots, a swap the state read holds, the id of the swap",
			during: []stream.ConfigIdentity{{ETag: etagB}}, read: stream.ConfigIdentity{ETag: etagB}, lastID: etagB,
			want: nil,
		},
		{
			name:   "no snapshots, a swap the state read holds, an unknown id",
			during: []stream.ConfigIdentity{{ETag: etagB}}, read: stream.ConfigIdentity{ETag: etagB}, lastID: unknownID,
			want: []string{etagB},
		},
		{
			name:   "newer swap queued during the read, the state read does not hold it, an older id, no later event",
			during: []stream.ConfigIdentity{change(ccc, 8)}, read: change(etagB, 7), lastID: etagA,
			want: []string{etagB, ccc},
		},
		{
			name:   "newer swap queued during the read, the state read does not hold it, an unknown id, no later event",
			during: []stream.ConfigIdentity{change(ccc, 8)}, read: change(etagB, 7), lastID: unknownID,
			want: []string{etagB, ccc},
		},
		{
			name:   "content A, B, A while away: the client holding A is not told again",
			during: []stream.ConfigIdentity{change(etagB, 8), change(etagA, 9)}, read: change(etagA, 9), lastID: etagA,
			want: nil,
		},
		{
			name:   "content A, B, A while away: the client holding B is told A once",
			during: []stream.ConfigIdentity{change(etagB, 8), change(etagA, 9)}, read: change(etagA, 9), lastID: etagB,
			want: []string{etagA},
		},
		{
			name:   "queued swap equal to the one the catch-up told: told once, an older id",
			during: []stream.ConfigIdentity{change(etagB, 7)}, read: change(etagB, 7), lastID: etagA,
			want: []string{etagB},
		},
		{
			name:   "queued swap equal to the one the catch-up told: told once, no id",
			during: []stream.ConfigIdentity{change(etagB, 7)}, read: change(etagB, 7),
			want: []string{etagB},
		},
		{
			name: "swap before the subscription: the state holds it, no id",
			read: change(etagB, 6),
			want: nil,
		},
		{
			name: "swap before the subscription: the state holds it, an older id",
			read: change(etagB, 6), lastID: etagA,
			want: []string{etagB},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewSSEBroker()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				client := bubbleClient(t, svc, resumeStream, swapDuringRead(t, svc, tt.during, tt.read), tt.lastID)

				synctest.Wait()
				assert.Equal(t, tt.want, nilIfEmpty(client.ids()))
			})
		})
	}
}

func nilIfEmpty(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}

	return ids
}

// A client that connects at the state of a swap is told of that swap's own event when it holds no id, and never of
// an older swap.
func TestSSEServiceDeliversTheEventOfTheStateTheClientConnectedAt(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		limiter := stream.NewLimiter()
		svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		client := bubbleClient(t, svc, resumeStream, atSnapshot(etagB, 6), "")

		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagA, 5)))
		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 6)))
		synctest.Wait()

		assert.Equal(t, []string{etagB}, client.ids())
		assert.EqualValues(t, 1, staleSSE(limiter))
	})
}

// A websocket connection that was given the state of a swap is sent that swap's own diff when it lands after the
// registration, and never an older one. The diff names the flags with their new values, so a repeat is harmless.
func TestWebsocketDeliversTheDiffOfTheSwapOfTheBaseline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// before are the swaps broadcast between the registration and the baseline
		before []uint64
		// after are the swaps broadcast after the baseline
		after []uint64
		// want are the swaps the connection is sent, in order
		want []uint64
		// baseline is the snapshot of the state the connection was given
		baseline uint64
	}{
		{name: "swap between registration and baseline", before: []uint64{6}, baseline: 6, want: []uint64{6}},
		{name: "two swaps, the state is the first", before: []uint64{6, 7}, baseline: 6, want: []uint64{6, 7}},
		{name: "swap after the baseline", baseline: 6, after: []uint64{7}, want: []uint64{7}},
		{name: "swap of the baseline after it", baseline: 6, after: []uint64{6, 7}, want: []uint64{6, 7}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			client := dial(t)
			svc.Register(client, "set")

			for _, snapshot := range tt.before {
				svc.BroadcastChange("set", snapshot, swapDiff("f"+digit(snapshot)))
			}

			svc.Baseline(client, tt.baseline)

			for _, snapshot := range tt.after {
				svc.BroadcastChange("set", snapshot, swapDiff("f"+digit(snapshot)))
			}

			for _, snapshot := range tt.want {
				diff := swapDiff("f" + digit(snapshot))
				assert.Equal(t, string(encoded(t, diff)), string(client.next(t)))
			}

			waitIdle(t, svc)
			assert.Equal(t, uint64(len(tt.want)), svc.Stats().Writes)
		})
	}
}

// Events published before a client subscribes are never replayed to it: the preamble is all it reads, and the next
// event arrives. The client-caching page says so.
func TestSSEServiceDoesNotReplayEventsToANewClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		lastID string
		before []stream.ConfigIdentity
	}{
		{name: "no event before", before: nil},
		{name: "one event before", before: []stream.ConfigIdentity{change(etagA, 5)}},
		{name: "five events before, an id", before: []stream.ConfigIdentity{
			change(etagA, 1), change(etagB, 2), change("ccc3", 3), change("ddd4", 4), change("eee5", 5),
		}, lastID: etagA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewSSEBroker()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				for _, config := range tt.before {
					require.NoError(t, svc.BroadcastConfigChange(resumeStream, config))
				}

				// no state is known: nothing is caught up either
				client := bubbleClient(t, svc, resumeStream, nil, tt.lastID)
				assert.Empty(t, client.ids())

				require.NoError(t, svc.BroadcastConfigChange(resumeStream, change("fff6", 6)))
				synctest.Wait()
				assert.Equal(t, []string{"fff6"}, client.ids())
			})
		})
	}
}

// An event that waits in the place of a client is superseded by a newer one: the client is told of the event the writer
// holds and then of the newest, never of the one in between.
func TestSSEServiceSupersedesAWaitingEventWithTheNewestOne(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		limiter := stream.NewLimiter()
		svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		client := bubbleClient(t, svc, resumeStream, atSnapshot(etagA, 0), etagA)
		release := client.holdWrites()

		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 0)))
		<-client.entered
		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagMoved, 0)))
		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagSentinel, 0)))

		release()
		synctest.Wait()

		assert.Equal(t, []string{etagB, etagSentinel}, client.ids())
		assert.EqualValues(t, 1, staleSSE(limiter))
	})
}

// digit is the decimal digit character of a snapshot number, as part of a flag or stream name.
func digit(snapshot uint64) string {
	return string(rune(min('0'+snapshot, math.MaxInt32)))
}
