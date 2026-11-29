package corehttp_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	keyedSetA   = "set-a"
	keyedSetB   = "set-b"
	keyedBound  = 5 * time.Second
	keyOld      = "key-old"
	keyNew      = "key-new"
	keyOther    = "key-other"
	connOld     = "old"
	connOther   = "other"
	connWithout = "without"
)

// keyedRuntime is a runtime that routes the keys to the flag sets (key to flag set name).
func keyedRuntime(routes map[string]string) *flagruntime.Runtime {
	built := &flagruntime.Runtime{Status: &flagruntime.Status{}, ByKey: map[string]*flagruntime.FlagSet{}}

	for key, set := range routes {
		built.ByKey[key] = &flagruntime.FlagSet{Name: set}
	}

	return built
}

// registerKeyed registers a connection of the flag set keyedSetA with a key and activates it, as the handler does.
func registerKeyed(t *testing.T, svc *stream.WebsocketServiceImpl, conn stream.WebsocketConnector, key string) {
	t.Helper()

	svc.RegisterKeyed(conn, keyedSetA, stream.KeyIdentity(key))
	require.True(t, svc.Activate(conn))
}

// closeSignal is a websocket connection that tells when it is closed, and can hold its close.
type closeSignal struct {
	closed chan struct{}
	hold   chan struct{}
}

func (*closeSignal) WriteJSON(any) error { return nil }

//nolint:unparam // the Close of a connection
func (c *closeSignal) Close() error {
	if c.hold != nil {
		<-c.hold
	}

	close(c.closed)

	return nil
}

func newCloseSignal() *closeSignal { return &closeSignal{closed: make(chan struct{})} }

// Revalidate closes the streams of the keys that do not route to their flag set anymore, with the same rights as a new
// request: a removed key, a withdrawn flag set and a key that moved go; a key that is still valid stays, so a rotation
// with an overlap window disconnects nobody.
func TestStreams_RevalidateKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		routes      map[string]string
		name        string
		wantRevoked []string
	}{
		{
			name:        "the key is removed, another key of the flag set stays",
			routes:      map[string]string{keyOther: keyedSetA},
			wantRevoked: []string{connOld},
		},
		{
			name:        "the flag set is withdrawn",
			routes:      map[string]string{},
			wantRevoked: []string{connOld, connOther},
		},
		{
			name:        "a rotation with an overlap disconnects nobody",
			routes:      map[string]string{keyOld: keyedSetA, keyNew: keyedSetA, keyOther: keyedSetA},
			wantRevoked: nil,
		},
		{
			name:        "the rotation ends",
			routes:      map[string]string{keyNew: keyedSetA, keyOther: keyedSetA},
			wantRevoked: []string{connOld},
		},
		{
			name:        "the key moves to another flag set",
			routes:      map[string]string{keyOld: keyedSetB, keyOther: keyedSetA},
			wantRevoked: []string{connOld},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			websockets := stream.NewWebsocketService()
			streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
				Websocket: websockets, SSE: stream.NewSSEService(), Label: t.Name(),
			})

			t.Cleanup(func() { _ = streams.Close(context.Background()) })

			conns := map[string]*closeSignal{
				connOld: newCloseSignal(), connOther: newCloseSignal(), connWithout: newCloseSignal(),
			}
			registerKeyed(t, websockets, conns[connOld], keyOld)
			registerKeyed(t, websockets, conns[connOther], keyOther)
			websockets.Register(conns[connWithout], keyedSetA)

			streams.Revalidate(keyedRuntime(tt.routes))

			assert.Equal(t, 3-len(tt.wantRevoked), streams.Connected().Websocket, "out of the list when it returns")

			for name, conn := range conns {
				revoked := false

				for _, want := range tt.wantRevoked {
					revoked = revoked || want == name
				}

				select {
				case <-conn.closed:
					assert.True(t, revoked, "%s was closed but is still valid", name)
				case <-time.After(waitForClose(revoked)):
					assert.False(t, revoked, "%s is revoked and was not closed", name)
				}
			}
		})
	}
}

// waitForClose is how long a test waits for a close: long for a connection that must be closed, short for one that must
// not (the answer is already settled by the revalidation).
func waitForClose(revoked bool) time.Duration {
	if revoked {
		return keyedBound
	}

	return 20 * time.Millisecond
}

// The swap does not wait for a connection that is slow to close: Revalidate returns with the client out of the list
// while its close is held, and the close runs after.
func TestStreams_RevalidateDoesNotWaitForTheClose(t *testing.T) {
	t.Parallel()

	websockets := stream.NewWebsocketService()
	streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
		Websocket: websockets, SSE: stream.NewSSEService(), Label: t.Name(),
	})

	conn := newCloseSignal()
	conn.hold = make(chan struct{})

	// registered after the streams: the held close ends before the streams are joined
	t.Cleanup(func() {
		select {
		case <-conn.hold:
		default:
			close(conn.hold)
		}

		require.NoError(t, streams.Close(context.Background()))
	})

	registerKeyed(t, websockets, conn, keyOld)

	done := make(chan struct{})

	go func() {
		streams.Revalidate(keyedRuntime(map[string]string{}))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(keyedBound):
		require.FailNow(t, "Revalidate waited for the close of a connection")
	}

	assert.Zero(t, streams.Connected().Websocket, "the revoked client is out of the list")

	select {
	case <-conn.closed:
		assert.Fail(t, "the close was held and did not run")
	default:
	}

	close(conn.hold)

	select {
	case <-conn.closed:
	case <-time.After(keyedBound):
		assert.Fail(t, "the close did not run once it was released")
	}
}

// A stream opened with an entry {id, sha256, expires} follows the entry, as a stream of a plain key follows its key: it
// stays while the entry routes to its flag set, and closes when the entry is removed, expired or moved.
func TestStreams_RevalidateKeys_Entries(t *testing.T) {
	t.Parallel()

	const entryKey = "k-7c1d9e52a0b84f3d8e6a21b5c4d3f9a8"

	now := clocktest.Instant()
	later, earlier := now.Add(time.Hour), now.Add(-time.Hour)

	entry := func(set string, expires *time.Time) map[[sha256.Size]byte]*flagruntime.KeyEntry {
		return map[[sha256.Size]byte]*flagruntime.KeyEntry{
			controlplane.HashKey(entryKey): {Set: &flagruntime.FlagSet{Name: set}, ID: "web-1", Expires: expires},
		}
	}

	tests := []struct {
		entries     map[[sha256.Size]byte]*flagruntime.KeyEntry
		name        string
		wantRevoked bool
	}{
		{name: "the entry stays", entries: entry(keyedSetA, nil), wantRevoked: false},
		{name: "the entry expires later", entries: entry(keyedSetA, &later), wantRevoked: false},
		{name: "the entry expired", entries: entry(keyedSetA, &earlier), wantRevoked: true},
		{name: "the entry expires now", entries: entry(keyedSetA, &now), wantRevoked: true},
		{name: "the entry moved to another flag set", entries: entry(keyedSetB, nil), wantRevoked: true},
		{name: "the entry is removed", entries: nil, wantRevoked: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			websockets := stream.NewWebsocketService()
			streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
				Websocket: websockets, SSE: stream.NewSSEService(), Label: t.Name(),
			})

			t.Cleanup(func() { _ = streams.Close(context.Background()) })

			byEntry, byPlain := newCloseSignal(), newCloseSignal()
			registerKeyed(t, websockets, byEntry, entryKey)
			registerKeyed(t, websockets, byPlain, keyOther)

			run := keyedRuntime(map[string]string{keyOther: keyedSetA})
			run.ByDigest = tt.entries

			streams.Revalidate(run)

			wantConnected := 2
			if tt.wantRevoked {
				wantConnected = 1
			}

			assert.Equal(t, wantConnected, streams.Connected().Websocket)

			select {
			case <-byEntry.closed:
				assert.True(t, tt.wantRevoked, "the stream of the entry was closed")
			case <-time.After(waitForClose(tt.wantRevoked)):
				assert.False(t, tt.wantRevoked, "the stream of the entry was not closed")
			}

			select {
			case <-byPlain.closed:
				assert.Fail(t, "the stream of the plain key was closed")
			case <-time.After(waitForClose(false)):
			}
		})
	}
}
