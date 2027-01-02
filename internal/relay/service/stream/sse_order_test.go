package stream_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// The events of one configuration that share a snapshot are ordered by their scheduled date: a client is never told of
// an earlier date after a later one.
func TestSSEBroker_BroadcastConfigChange_ScheduledOrder(t *testing.T) {
	t.Parallel()

	const (
		stepOne   = etagB + "~s1"
		stepTwo   = etagB + "~s2"
		stepThree = etagB + "~s3"
	)

	config := func(etag, stamp string, snapshot uint64) stream.ConfigIdentity {
		return stream.ConfigIdentity{ETag: etag, Stamp: stamp, Snapshot: snapshot}
	}

	tests := []struct {
		name   string
		lastID string
		// state is what the flag set serves when the client connects
		state       stream.ConfigIdentity
		live        []stream.ConfigIdentity
		wantCatchUp []string
		want        []string
	}{
		{
			name: "an earlier date after the resumed state", lastID: etagA, state: config(etagB, "s2", 6),
			live: []stream.ConfigIdentity{config(etagB, "s1", 6)}, wantCatchUp: []string{stepTwo},
		},
		{
			// a scheduled change carries the latest swap of the relay, which another flag set may have made
			name:   "an earlier date with a later snapshot after the resumed state",
			lastID: etagA, state: config(etagB, "s2", 6),
			live: []stream.ConfigIdentity{config(etagB, "s1", 9)}, wantCatchUp: []string{stepTwo},
		},
		{
			name: "no date after the resumed state of a date", lastID: etagA, state: config(etagB, "s2", 6),
			live: []stream.ConfigIdentity{config(etagB, "", 6)}, wantCatchUp: []string{stepTwo},
		},
		{
			name: "an earlier date after the resumed state the client holds", lastID: stepTwo,
			state: config(etagB, "s2", 6), live: []stream.ConfigIdentity{config(etagB, "s1", 6)},
		},
		{
			name: "an earlier date after a later live one", state: config(etagB, "", 6),
			live: []stream.ConfigIdentity{config(etagB, "s2", 6), config(etagB, "s1", 6)}, want: []string{stepTwo},
		},
		{
			name: "a later date is told", lastID: etagA, state: config(etagB, "s2", 6),
			live: []stream.ConfigIdentity{config(etagB, "s3", 6)}, wantCatchUp: []string{stepTwo},
			want: []string{stepThree},
		},
		{
			name: "another configuration of a later snapshot is told", lastID: etagA, state: config(etagB, "s2", 6),
			live: []stream.ConfigIdentity{config(etagA, "", 7)}, wantCatchUp: []string{stepTwo}, want: []string{etagA},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewSSEBroker()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				state := func() (stream.ConfigIdentity, error) { return tt.state, nil }
				client := bubbleClient(t, svc, resumeStream, state, tt.lastID)
				assert.ElementsMatch(t, tt.wantCatchUp, client.ids())

				for _, next := range tt.live {
					require.NoError(t, svc.BroadcastConfigChange(resumeStream, next))
					synctest.Wait()
				}

				assert.Equal(t, tt.want, nilIfEmpty(client.ids()))
			})
		})
	}
}
