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

// gatedAnnouncerConfig gives a config dialled through DialAnnouncer: the first dial tells it is running and blocks
// until release is closed. announces counts the calls of Announce, dials the calls of the dial.
func gatedAnnouncerConfig(
	client *fakeClient, now time.Time,
) (cfg *kvusage.Config, dialing, release chan struct{}, announces, dials *atomic.Int32) {
	cfg = testConfig(client, now)
	dialing, release = make(chan struct{}), make(chan struct{})
	announces, dials = new(atomic.Int32), new(atomic.Int32)

	cfg.Dial = nil
	cfg.DialAnnouncer = func() (kvusage.Announcer, error) {
		if dials.Add(1) == 1 {
			close(dialing)
			<-release
		}

		return client, nil
	}
	cfg.Announce = func(ctx context.Context, conn kvusage.Announcer) error {
		announces.Add(1)

		return conn.Set(ctx, "note", "retentions")
	}

	return cfg, dialing, release, announces, dials
}

// A second flush that comes while a DialAnnouncer dial is in flight waits for it: one dial, one announcement.
func TestEngine_Export_AnnouncerDialInFlight(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()
	cfg, dialing, release, announces, dials := gatedAnnouncerConfig(client, now)

	eng := kvusage.New()
	flushed := make(chan error, 2)

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-dialing

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	close(release)
	require.NoError(t, <-flushed)
	require.NoError(t, <-flushed)

	assert.Equal(t, int32(1), dials.Load())
	assert.Equal(t, int32(1), announces.Load())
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
	cfg, dialing, release, announces, _ := gatedAnnouncerConfig(client, now)

	eng := kvusage.New()
	flushed := make(chan error, 1)

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-dialing

	require.NoError(t, eng.Close())
	close(release)

	require.ErrorIs(t, <-flushed, errFakeClosed)
	assert.Equal(t, 1, client.closes)
	assert.Zero(t, announces.Load())

	client.mu.Lock()
	defer client.mu.Unlock()

	assert.NotContains(t, client.kv, "note")
}
