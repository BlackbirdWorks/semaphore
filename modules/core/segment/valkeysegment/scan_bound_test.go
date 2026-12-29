package valkeysegment_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// shortLookup is the timeout of a lookup in the tests of the time that a scan has.
const shortLookup = 20 * time.Millisecond

// outlast returns after a lookup timeout of shortLookup has passed: it asks a server that does not answer.
func outlast(t *testing.T) {
	t.Helper()

	srv := newStubServer(t)

	prov, err := valkeysegment.Dial(srv.clientOption(), &valkeysegment.Options{
		Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}}, Timeout: shortLookup,
	})
	require.NoError(t, err)
	t.Cleanup(prov.Close)
	t.Cleanup(srv.Release)

	srv.Hang()
	require.Error(t, prov.Contains(context.Background(), []segment.Lookup{{Segment: snapAlpha, ID: idAlice}}))
}

// TestHolder_Refresh_SlowerThanALookup pins that a snapshot read has the time of the refresh, not of a lookup: the
// connection of the scan is opened, and a page is answered, also when that takes longer than a lookup may.
func TestHolder_Refresh_SlowerThanALookup(t *testing.T) {
	t.Parallel()

	handshake := func(srv *stubServer) (<-chan struct{}, func()) { return srv.HangHandshake(), srv.ReleaseHandshake }
	page := func(srv *stubServer) (<-chan struct{}, func()) { return srv.HangOne(), srv.Release }

	tests := []struct {
		slow    func(srv *stubServer) (<-chan struct{}, func())
		name    string
		cluster bool
	}{
		{name: "a standalone server is slow to accept the connection", slow: handshake},
		{name: "a primary of a cluster is slow to accept the connection", slow: handshake, cluster: true},
		{name: "a page is slow", slow: page},
		{name: "a page of a cluster is slow", slow: page, cluster: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.setMembers(snapSetKey, idAlice)

			if tt.cluster {
				serveCluster(t, srv)
			}

			prov, err := valkeysegment.Dial(srv.clientOption(), &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
				Timeout:  shortLookup, ConnWriteTimeout: shutdownBound,
			})
			require.NoError(t, err)
			t.Cleanup(prov.Close)

			holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{})
			require.NoError(t, err)

			entered, release := tt.slow(srv)
			t.Cleanup(release)

			done := make(chan error, 1)

			go func() { done <- holder.Refresh(context.Background()) }()

			<-entered
			outlast(t)
			release()

			require.NoError(t, <-done)

			set, _ := holder.Held()
			require.NotNil(t, set)
			assert.ElementsMatch(t, []string{idAlice}, slices.Collect(set.All()))
		})
	}
}

// requireCanceled waits, for a bounded time, for a failure and requires it to be the end of the context.
func requireCanceled(t *testing.T, failed <-chan error) {
	t.Helper()

	select {
	case err := <-failed:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(shutdownBound):
		require.FailNow(t, "the second scan waits for the pool past the end of its context")
	}
}

// TestProvider_Members_PoolFull pins that a scan which waits for a connection of a full pool ends with its context.
func TestProvider_Members_PoolFull(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cluster bool
	}{
		{name: "a standalone server"},
		{name: "a cluster", cluster: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.setMembers(snapSetKey, idAlice)

			if tt.cluster {
				serveCluster(t, srv)
			}

			opt := srv.clientOption()
			opt.BlockingPoolSize = 1

			prov, err := valkeysegment.Dial(opt, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
			})
			require.NoError(t, err)
			t.Cleanup(prov.Close)

			ended, cancel := context.WithCancel(context.Background())
			cancel()

			second := make(chan error, 1)

			// the first scan holds the one connection while its consumer runs
			for _, firstErr := range prov.Members(context.Background(), snapAlpha) {
				require.NoError(t, firstErr)

				go func() {
					for _, readErr := range prov.Members(ended, snapAlpha) {
						second <- readErr
					}
				}()

				requireCanceled(t, second)
			}
		})
	}
}
