package kvusage_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

// gatedAnnouncer is a config dialled through DialAnnouncer: the first dial tells it is running and blocks until
// release is closed. announces counts the calls of Announce, dials the calls of the dial.
type gatedAnnouncer struct {
	cfg       *kvusage.Config
	dialing   chan struct{}
	release   chan struct{}
	announces atomic.Int32
	dials     atomic.Int32
}

func newGatedAnnouncer(client *fakeClient, now time.Time) *gatedAnnouncer {
	gate := &gatedAnnouncer{
		cfg: testConfig(client, now), dialing: make(chan struct{}), release: make(chan struct{}),
	}

	gate.cfg.Dial = nil
	gate.cfg.DialAnnouncer = func() (kvusage.Announcer, error) {
		if gate.dials.Add(1) == 1 {
			close(gate.dialing)
			<-gate.release
		}

		return client, nil
	}
	gate.cfg.Announce = func(ctx context.Context, conn kvusage.Announcer) error {
		gate.announces.Add(1)

		return conn.Set(ctx, "note", "retentions")
	}

	return gate
}

// A second flush that comes while a DialAnnouncer dial is in flight waits for it: one dial, one announcement.
func TestEngine_Export_AnnouncerDialInFlight(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()
	gate := newGatedAnnouncer(client, now)

	eng := kvusage.New()
	flushed := make(chan error, 2)

	go func() { flushed <- eng.Export(t.Context(), gate.cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-gate.dialing

	go func() { flushed <- eng.Export(t.Context(), gate.cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	close(gate.release)
	require.NoError(t, <-flushed)
	require.NoError(t, <-flushed)

	assert.Equal(t, int32(1), gate.dials.Load())
	assert.Equal(t, int32(1), gate.announces.Load())
	assert.Zero(t, client.closes)

	client.mu.Lock()
	defer client.mu.Unlock()

	assert.Equal(t, "retentions", client.kv["note"])
}

// Close during a DialAnnouncer dial: the client the dial returns is closed and never announced.
func TestEngine_Export_AnnouncerDialClosedMeanwhile(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()
	gate := newGatedAnnouncer(client, now)

	eng := kvusage.New()
	flushed := make(chan error, 1)

	go func() { flushed <- eng.Export(t.Context(), gate.cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-gate.dialing

	require.NoError(t, eng.Close())
	close(gate.release)

	require.ErrorIs(t, <-flushed, errFakeClosed)
	assert.Equal(t, 1, client.closes)
	assert.Zero(t, gate.announces.Load())

	client.mu.Lock()
	defer client.mu.Unlock()

	assert.NotContains(t, client.kv, "note")
}
