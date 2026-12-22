package semaphore_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	failedToConnectTo             = "Failed to connect to WebSocket"
	getWsV1Route                  = "GET /ws/v1/flag/change"
	rightFlag                     = "right-flag"
	websocketServiceCleanupFailed = "websocket service cleanup failed"
	wrongFlag                     = "wrong-flag"
	headerAPIKey                  = "X-Api-Key"
	headerAuthorization           = "Authorization"
)

// newDefaultFlagsetMgr is a flagset manager in default mode (no flagsets configured).
// registerBound is the budget of one wait of these tests; every wait ends on its signal.
const registerBound = 5 * time.Second

var errNoFlagSetAssociated = errors.New("no flag set associated to the API key")

// deadlineRecorder keeps the write deadlines that were set on the connections of a server.
type deadlineRecorder struct {
	reached   chan struct{}
	deadlines []time.Time
	// first is the wanted number of deadlines, copied when the last of them was set: pings go on while the test reads.
	first []time.Time
	want  int
	mu    sync.Mutex
	// failWrites makes every write fail: its deadline has passed.
	failWrites bool
}

type recordingConn struct {
	net.Conn

	recorder *deadlineRecorder
}

type recordingListener struct {
	net.Listener

	recorder *deadlineRecorder
}

func newDefaultFlagsetMgr() *mockFlagsetManagerSSE {
	return &mockFlagsetManagerSSE{flagsetName: fixtures.FlagsetDefault, isDefault: true}
}

func Test_websocket_flag_change(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		flagChange  notifier.DiffCache
		wantMessage string
	}{
		{
			name: "Update 1 flag",
			flagChange: notifier.DiffCache{
				Deleted: nil,
				Added:   nil,
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyMy: {
						Before: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								"A": new(any(true)),
								"B": new(any(false)),
							},
							DefaultRule: &flagdef.Rule{
								VariationResult: new("A"),
							},
						},
						After: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								"A": new(any(true)),
								"B": new(any(false)),
							},
							DefaultRule: &flagdef.Rule{
								VariationResult: new("B"),
							},
						},
					},
				},
			},
			wantMessage: `{"added":null,"deleted":null,"updated":{"my-flag":{"old_value":{"variations":{"A":true,"B":false` +
				`},"defaultRule":{"variation":"A"}},"new_value":{"variations":{"A":true,"B":false},"defaultRule":{"variation` +
				`":"B"}}}}}`,
		},
		{
			name: "Update remove and add flag at the same time",
			flagChange: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{
					"flag-1": &flagdef.InternalFlag{
						Variations: &map[string]*any{
							"A": new(any(true)),
							"B": new(any(false)),
						},
						DefaultRule: &flagdef.Rule{
							VariationResult: new("A"),
						},
					},
				},
				Added: map[string]flagdef.Flag{
					"flag-2": &flagdef.InternalFlag{
						Variations: &map[string]*any{
							"A": new(any(true)),
							"B": new(any(false)),
						},
						DefaultRule: &flagdef.Rule{
							VariationResult: new("A"),
						},
					},
				},
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyMy: {
						Before: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								"A": new(any(true)),
								"B": new(any(false)),
							},
							DefaultRule: &flagdef.Rule{
								VariationResult: new("A"),
							},
						},
						After: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								"A": new(any(true)),
								"B": new(any(false)),
							},
							DefaultRule: &flagdef.Rule{
								VariationResult: new("B"),
							},
						},
					},
				},
			},
			wantMessage: `{"added":{"flag-2":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"A"}}},"deleted` +
				`":{"flag-1":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"A"}}},"updated":{"my-flag":{"old` +
				`_value":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"A"}},"new_value":{"variations":{"A":` +
				`true,"B":false},"defaultRule":{"variation":"B"}}}}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create context with timeout for the entire test
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			defer func() {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = websocketService.Close(context.Background())
				// Wait for cleanup to complete to avoid leaking goroutines in tests.
				cleanupErr := websocketService.WaitForCleanup(cleanupContext(t))
				if cleanupErr != nil {
					assert.NoError(t, cleanupErr, websocketServiceCleanupFailed)
				}
			}()

			ctrl := semaphore.NewWsFlagChange(websocketService, newDefaultFlagsetMgr())
			e := http.NewServeMux()
			e.Handle(getWsV1Route, helper.Handle(ctrl.Handler, false))

			testServer := httptest.NewServer(e)
			defer testServer.Close()

			url := "ws" + strings.TrimPrefix(testServer.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath

			// Create websocket connection with timeout
			dialer := &websocket.Dialer{
				HandshakeTimeout: 10 * time.Second,
			}
			wsConn, resp, err := dialer.DialContext(ctx, url, nil)
			require.NoError(t, err, failedToConnectTo)
			t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })

			defer func() {
				//idioms:allow wallclock: socket deadline uses Go runtime poller clock
				require.NoError(t, wsConn.SetWriteDeadline(time.Now().Add(5*time.Second)))
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = wsConn.Close()
			}()

			// Set read deadline to prevent hanging
			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			err = wsConn.SetReadDeadline(time.Now().Add(10 * time.Second))
			require.NoError(t, err)

			// The first message the client receives is the one that proves that its connection is registered
			// in the service: broadcast until it arrives instead of sleeping.
			received, firstMsg := readFirstMessage(wsConn)
			broadcastUntilRegistered(t, websocketService, tt.flagChange, firstMsg)

			assert.JSONEq(t, tt.wantMessage, string(<-received))
		})
	}
}

// readFirstMessage reads the connection in the background. The first message is sent on the first channel and
// then its arrival is signalled on the second one, which is what broadcastUntilRegistered waits for.
func readFirstMessage(wsConn *websocket.Conn) (<-chan []byte, <-chan struct{}) {
	received := make(chan []byte, 1)
	firstMsg := make(chan struct{}, 1)

	go func() {
		first := true

		for {
			_, msg, err := wsConn.ReadMessage()
			if err != nil {
				return
			}

			if first {
				first = false

				received <- msg

				firstMsg <- struct{}{}
			}
		}
	}()

	return received, firstMsg
}

// broadcastUntilRegistered waits until the service holds the connection of the client, then broadcasts and waits for
// the client to confirm receipt of the message (signalled on firstMsg). The connection count is the signal that the
// connection is in the service's client map: a broadcast before it would hit an empty map and the test would pass
// vacuously without exercising the write path. The service has no hook for it, so the count is polled; the wait for
// the message has its own budget and ends on the message.
func broadcastUntilRegistered(
	t *testing.T,
	svc *stream.WebsocketBroker,
	diff notifier.DiffCache,
	firstMsg <-chan struct{},
) {
	t.Helper()

	require.Eventually(t, func() bool { return svc.Connections() == 1 }, registerBound, time.Millisecond,
		"the connection is registered in the service")

	svc.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)

	ctx, cancel := context.WithTimeout(t.Context(), registerBound)
	defer cancel()

	select {
	case <-firstMsg:
	case <-ctx.Done():
		require.Fail(t, "the broadcast did not reach the client")
	}
}

// Test_websocket_concurrent_writes is a regression test for issue #5463.
// The ping loop and the flag-change broadcast both write to the same websocket
// connection. Without synchronization gorilla/websocket panics with
// "concurrent write to websocket connection" and crashes the relay proxy.
// Run with -race to surface the data race if the writes are not serialized.
// Observable outcome: no panic and no data race (race detector) while the ping loop and the broadcasts write the same
// connection.
func Test_websocket_concurrent_writes(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = websocketService.Close(context.Background())

		cleanupErr := websocketService.WaitForCleanup(cleanupContext(t))
		if cleanupErr != nil {
			assert.NoError(t, cleanupErr, websocketServiceCleanupFailed)
		}
	}()

	ctrl := semaphore.NewWsFlagChange(websocketService, newDefaultFlagsetMgr())
	e := http.NewServeMux()
	e.Handle(getWsV1Route, helper.Handle(ctrl.Handler, false))

	testServer := httptest.NewServer(e)
	defer testServer.Close()

	url := "ws" + strings.TrimPrefix(testServer.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath

	dialer := &websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	wsConn, resp, err := dialer.DialContext(ctx, url, nil)
	require.NoError(t, err, failedToConnectTo)
	t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })

	defer func() {
		//idioms:allow wallclock: socket deadline uses Go runtime poller clock
		//nolint:errcheck // best-effort socket deadline update
		_ = wsConn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = wsConn.Close()
	}()

	// Drain incoming messages so the server-side writes can make progress, and
	// signal the first one so we know the connection is registered.
	clientDone := make(chan struct{})
	firstMsg := make(chan struct{}, 1)

	go func() {
		defer close(clientDone)

		first := true

		for {
			_, _, readMessageErr := wsConn.ReadMessage()
			if readMessageErr != nil {
				return
			}

			if first {
				first = false

				firstMsg <- struct{}{}
			}
		}
	}()

	diff := notifier.DiffCache{
		Updated: map[string]notifier.DiffUpdated{
			fixtures.FlagKeyMy: {
				Before: &flagdef.InternalFlag{
					DefaultRule: &flagdef.Rule{VariationResult: new("A")},
				},
				After: &flagdef.InternalFlag{
					DefaultRule: &flagdef.Rule{VariationResult: new("B")},
				},
			},
		},
	}

	// Confirm the connection is registered before the flood; a fixed sleep is
	// fragile on loaded CI runners (see broadcastUntilRegistered).
	broadcastUntilRegistered(t, websocketService, diff, firstMsg)

	// Fire many broadcasts concurrently while the 1s ping loop is running.
	// This reproduces both concurrency vectors: broadcast vs ping and
	// broadcast vs broadcast (BroadcastFlagChanges only holds an RLock).
	const (
		broadcasters   = 8
		broadcastsEach = 50
	)

	var wg sync.WaitGroup
	for range broadcasters {
		wg.Go(func() {
			for range broadcastsEach {
				websocketService.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)
			}
		})
	}

	wg.Wait()

	// Close the connection and make sure the client goroutine stops.
	//nolint:errcheck // best-effort cleanup in test teardown
	_ = wsConn.Close()

	waitCtx, cancelWait := context.WithTimeout(t.Context(), registerBound)
	defer cancelWait()

	select {
	case <-clientDone:
	case <-waitCtx.Done():
		require.Fail(t, "client read loop did not stop")
	}
}

// Test_websocket_legacy_handler verifies the deprecated LegacyHandler endpoint
// still delegates to Handler and pushes flag changes to the client.
func Test_websocket_legacy_handler(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = websocketService.Close(context.Background())

		cleanupErr := websocketService.WaitForCleanup(cleanupContext(t))
		if cleanupErr != nil {
			assert.NoError(t, cleanupErr, websocketServiceCleanupFailed)
		}
	}()

	ctrl := semaphore.NewWsFlagChange(websocketService, newDefaultFlagsetMgr())
	e := http.NewServeMux()
	e.Handle(getWsV1Route, helper.Handle(ctrl.LegacyHandler, false))

	testServer := httptest.NewServer(e)
	defer testServer.Close()

	url := "ws" + strings.TrimPrefix(testServer.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath
	dialer := &websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	wsConn, resp, err := dialer.DialContext(ctx, url, nil)
	require.NoError(t, err, failedToConnectTo)
	t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = wsConn.Close() }()

	//idioms:allow wallclock: socket deadline uses Go runtime poller clock
	require.NoError(t, wsConn.SetReadDeadline(time.Now().Add(10*time.Second)))

	diff := notifier.DiffCache{
		Updated: map[string]notifier.DiffUpdated{
			fixtures.FlagKeyMy: {
				Before: &flagdef.InternalFlag{
					DefaultRule: &flagdef.Rule{VariationResult: new("A")},
				},
				After: &flagdef.InternalFlag{
					DefaultRule: &flagdef.Rule{VariationResult: new("B")},
				},
			},
		},
	}
	// the first message the client receives proves that its connection is registered in the service
	received, firstMsg := readFirstMessage(wsConn)
	broadcastUntilRegistered(t, websocketService, diff, firstMsg)

	expected, err := json.Marshal(diff, jsonkit.Wire())
	require.NoError(t, err)
	assert.JSONEq(t, string(expected), string(<-received))
}

// Test_websocket_flagset_scoping verifies that, with flagsets, a client is
// registered on the flagset of its API key and only receives its changes.
func Test_websocket_flagset_scoping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		handler        func(*semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error
		wantFlag       string
		wantAbsentFlag string
	}{
		{
			name:           "handler",
			handler:        func(c *semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error { return c.Handler },
			wantFlag:       rightFlag,
			wantAbsentFlag: wrongFlag,
		},
		{
			name: "legacy handler",
			handler: func(c *semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error {
				return c.LegacyHandler
			},
			wantFlag:       rightFlag,
			wantAbsentFlag: wrongFlag,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = websocketService.Close(context.Background()) }()

			flagsetMgr := &mockFlagsetManagerSSE{flagsetName: fixtures.FlagsetCamel, isDefault: false}
			ctrl := semaphore.NewWsFlagChange(websocketService, flagsetMgr)
			e := http.NewServeMux()
			e.Handle("GET /ws", helper.Handle(tt.handler(ctrl), false))

			testServer := httptest.NewServer(e)
			defer testServer.Close()

			url := "ws" + strings.TrimPrefix(
				testServer.URL,
				fixtures.KindHTTP,
			) + "/ws?apiKey=" + testsecret.Decode(
				"a2V5LWE=",
			)
			wsConn, resp, err := websocket.DefaultDialer.DialContext(ctx, url, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = wsConn.Close() }()

			msgs := pumpMessages(wsConn)

			diff := func(flagName string) notifier.DiffCache {
				return notifier.DiffCache{Added: map[string]flagdef.Flag{flagName: &flagdef.InternalFlag{}}}
			}

			// The connection count is the signal that the connection is registered; one broadcast then reaches the
			// client. The waits below share one budget.
			waitCtx, cancelWait := context.WithTimeout(t.Context(), registerBound)
			defer cancelWait()

			require.Eventually(t, func() bool { return websocketService.Connections() == 1 }, registerBound,
				time.Millisecond, "the connection is registered in the service")

			websocketService.BroadcastFlagChanges(fixtures.FlagsetCamel, diff("probe-flag"))

			select {
			case <-msgs:
			case <-waitCtx.Done():
				require.Fail(t, "the probe broadcast did not reach the client")
			}

			// The connection is registered and the writes are ordered: if the flagsetB
			// broadcast reached the client, it would be read before the flagsetA one.
			websocketService.BroadcastFlagChanges("flagsetB", diff(tt.wantAbsentFlag))
			websocketService.BroadcastFlagChanges(fixtures.FlagsetCamel, diff(tt.wantFlag))

			awaitFlagMessage(waitCtx, t, msgs, tt.wantFlag, tt.wantAbsentFlag)
		})
	}
}

// pumpMessages reads the messages of the connection into a channel that is closed when the connection ends.
func pumpMessages(wsConn *websocket.Conn) <-chan string {
	msgs := make(chan string, 64)

	go func() {
		defer close(msgs)

		for {
			_, msg, readMessageErr := wsConn.ReadMessage()
			if readMessageErr != nil {
				return
			}

			msgs <- string(msg)
		}
	}()

	return msgs
}

// awaitFlagMessage reads messages until one names the wanted flag. No message may name the absent flag.
func awaitFlagMessage(ctx context.Context, t *testing.T, msgs <-chan string, wantFlag, absentFlag string) {
	t.Helper()

	for {
		select {
		case msg, ok := <-msgs:
			require.True(t, ok, "websocket connection closed before receiving the flag change")
			require.NotContains(t, msg, absentFlag)

			if strings.Contains(msg, wantFlag) {
				return
			}
		case <-ctx.Done():
			require.Fail(t, "the flagsetA broadcast never reached the client")
		}
	}
}

// Test_websocket_flagset_not_resolved verifies that the connection is rejected
// before the websocket upgrade when no flagset can be resolved from the API key.
func Test_websocket_flagset_not_resolved(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		handler    func(*semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error
		query      string
		wantStatus int
	}{
		{
			name:       "handler: no apiKey",
			handler:    func(c *semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error { return c.Handler },
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "handler: apiKey not associated to a flagset",
			handler:    func(c *semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error { return c.Handler },
			query:      "?apiKey=unknown",
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "legacy handler: no apiKey",
			handler: func(c *semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error {
				return c.LegacyHandler
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "legacy handler: apiKey not associated to a flagset",
			handler: func(c *semaphore.WSFlagChange) func(http.ResponseWriter, *http.Request) error {
				return c.LegacyHandler
			},
			query:      "?apiKey=unknown",
			wantStatus: http.StatusBadRequest,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = websocketService.Close(context.Background()) }()

			flagsetMgr := &mockFlagsetManagerSSE{
				isDefault: false,
				err:       errNoFlagSetAssociated,
			}
			ctrl := semaphore.NewWsFlagChange(websocketService, flagsetMgr)
			e := http.NewServeMux()
			e.Handle("GET /ws", helper.Handle(tt.handler(ctrl), false))

			testServer := httptest.NewServer(e)
			defer testServer.Close()

			url := "ws" + strings.TrimPrefix(testServer.URL, fixtures.KindHTTP) + "/ws" + tt.query

			ws, resp, err := websocket.DefaultDialer.Dial(url, nil)
			if ws != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = ws.Close()
			}

			require.ErrorIs(t, err, websocket.ErrBadHandshake)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
		})
	}
}

// A client without a key is registered as anonymous: the service closes it when the access ends, and the client sees
// the connection end. A client with a key of the same flag set stays.
func Test_websocket_anonymous_client_is_closed(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Second

	websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = websocketService.Close(context.Background()) }()

	flagsetMgr := &mockFlagsetManagerSSE{flagsetName: fixtures.FlagsetCamel, isDefault: false}
	ctrl := semaphore.NewWsFlagChange(websocketService, flagsetMgr)
	mux := http.NewServeMux()
	mux.Handle("GET /ws", helper.Handle(ctrl.Handler, false))

	testServer := httptest.NewServer(mux)
	defer testServer.Close()

	base := "ws" + strings.TrimPrefix(testServer.URL, fixtures.KindHTTP) + "/ws"

	dial := func(query string) *websocket.Conn {
		conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), base+query, nil)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = conn.Close() })

		return conn
	}

	anonymous, keyed := dial(""), dial("?apiKey="+testsecret.Decode("a2V5LWE="))

	require.Eventually(t, func() bool { return websocketService.Connections() == 2 }, bound, time.Millisecond,
		"both clients are registered")

	for _, closeConn := range websocketService.DisconnectAnonymous("") {
		closeConn()
	}

	closeCtx, cancelClose := context.WithTimeout(t.Context(), bound)
	defer cancelClose()

	closed := make(chan error, 1)

	go func() {
		_, _, err := anonymous.ReadMessage()
		closed <- err
	}()

	select {
	case err := <-closed:
		require.Error(t, err, "the anonymous client sees its connection end")
	case <-closeCtx.Done():
		require.FailNow(t, "the anonymous client was not closed")
	}

	require.Eventually(t, func() bool { return websocketService.Connections() == 1 }, bound, time.Millisecond,
		"only the client with a key is left")

	require.NoError(t, keyed.WriteMessage(websocket.PingMessage, nil), "the client with a key is still connected")
}

// The key of a stream comes from X-API-Key, from an Authorization bearer token or from the query (the header wins), a
// key that the manager does not know is refused, and the end of the request context (the drain of the shutdown) ends
// a connection that is blocked on its read.
func TestWSFlagChange_Handler(t *testing.T) {
	t.Parallel()

	knownKey := testsecret.Decode("a2V5LWE=")

	tests := []struct {
		name       string
		header     http.Header
		query      string
		wantStatus int
	}{
		{
			name: "key in X-API-Key", header: http.Header{headerAPIKey: {knownKey}},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name: "key in Authorization Bearer", header: http.Header{headerAuthorization: {"Bearer " + knownKey}},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{name: "key in the query", query: "?apiKey=" + knownKey, wantStatus: http.StatusSwitchingProtocols},
		{
			name:       "the header beats the query",
			header:     http.Header{headerAPIKey: {knownKey}},
			query:      "?apiKey=" + testsecret.Decode("b3RoZXIta2V5"),
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name: "a wrong key is refused", header: http.Header{headerAPIKey: {testsecret.Decode("b3RoZXIta2V5")}},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:   "a wrong header key is refused although the query key is right",
			header: http.Header{headerAPIKey: {testsecret.Decode("b3RoZXIta2V5")}}, query: "?apiKey=" + knownKey,
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = websocketService.Close(context.Background()) }()

			flagsetMgr := &mockFlagsetManagerSSE{flagsetName: fixtures.FlagsetCamel, wantKey: knownKey}
			ctrl := semaphore.NewWsFlagChange(websocketService, flagsetMgr)
			ends := make(chan context.CancelFunc, 1)

			mux := http.NewServeMux()
			mux.Handle("GET /ws", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx, cancel := context.WithCancel(r.Context())
				defer cancel()

				select {
				case ends <- cancel:
				default:
				}

				helper.Handle(ctrl.Handler, false).ServeHTTP(w, r.WithContext(ctx))
			}))

			testServer := httptest.NewServer(mux)
			defer testServer.Close()

			url := "ws" + strings.TrimPrefix(testServer.URL, fixtures.KindHTTP) + "/ws" + tt.query

			conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, tt.header)
			if conn != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = conn.Close() })
			}

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			require.NoError(t, resp.Body.Close())

			if tt.wantStatus != http.StatusSwitchingProtocols {
				require.ErrorIs(t, err, websocket.ErrBadHandshake)
				assert.Equal(t, 0, websocketService.Connections())

				return
			}

			require.NoError(t, err)
			require.Eventually(
				t,
				func() bool { return websocketService.Connections() == 1 },
				10*time.Second,
				time.Millisecond,
			)

			(<-ends)()

			closed := make(chan error, 1)

			go func() {
				_, _, readErr := conn.ReadMessage()
				closed <- readErr
			}()

			select {
			case readErr := <-closed:
				require.Error(t, readErr)
			case <-t.Context().Done():
				require.FailNow(t, "the connection did not end with its request")
			}

			require.Eventually(
				t,
				func() bool { return websocketService.Connections() == 0 },
				10*time.Second,
				time.Millisecond,
			)
		})
	}
}

// set records a deadline; a deadline that is not zero is a deadline of a write, and the recorder tells when it has
// seen the wanted number of them.
func (r *deadlineRecorder) set(deadline time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if deadline.IsZero() {
		return
	}

	r.deadlines = append(r.deadlines, deadline)

	if len(r.deadlines) == r.want {
		r.first = append([]time.Time(nil), r.deadlines...)
		close(r.reached)
	}
}

func (r *deadlineRecorder) seen() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.first != nil {
		return r.first
	}

	return append([]time.Time(nil), r.deadlines...)
}

// SetWriteDeadline records the deadline and sets it; a recorder that fails the writes sets a deadline that has passed.
func (c recordingConn) SetWriteDeadline(deadline time.Time) error {
	c.recorder.set(deadline)

	if c.recorder.failWrites {
		deadline = time.Unix(1, 0)
	}

	err := c.Conn.SetWriteDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set write deadline: %w", err)
	}

	return nil
}

func (l recordingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, fmt.Errorf("accept: %w", err)
	}

	return recordingConn{Conn: conn, recorder: l.recorder}, nil
}

// wsServer serves the handler on a listener that records the write deadlines, and returns a client connected to it
// and a channel that is closed when the handler returned.
func wsServer(
	t *testing.T, svc stream.WebsocketService, recorder *deadlineRecorder, opts ...semaphore.WSOption,
) (*websocket.Conn, <-chan struct{}) {
	t.Helper()

	ctrl := semaphore.NewWsFlagChange(svc, newDefaultFlagsetMgr(), opts...)
	finished := make(chan struct{})
	mux := http.NewServeMux()

	handle := helper.Handle(ctrl.Handler, false)

	mux.HandleFunc(getWsV1Route, func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)

		handle.ServeHTTP(w, r)
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.Listener = recordingListener{Listener: srv.Listener, recorder: recorder}
	srv.Start()
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath

	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	return conn, finished
}

// Every write of a connection, a ping or a message, runs on a deadline that was set right before it: the deadline of
// an earlier write is never the one of a later write, however long the connection was quiet. The deadlines are set on
// real time, so each is later than the one before, and a connection that is written once has one.
func TestWSFlagChange_Handler_deadlines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		interval time.Duration
		// messages makes the test broadcast flag changes until the first one arrives
		messages  bool
		wantCount int
	}{
		{name: "pings", interval: 5 * time.Millisecond, wantCount: 3},
		{name: "messages", interval: time.Hour, messages: true, wantCount: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			recorder := &deadlineRecorder{reached: make(chan struct{}), want: tt.wantCount}
			conn, _ := wsServer(t, svc, recorder, semaphore.WithPingInterval(tt.interval))

			received, firstMsg := readFirstMessage(conn)

			if tt.messages {
				broadcastUntilRegistered(t, svc, notifier.DiffCache{}, firstMsg)
				<-received
			}

			<-recorder.reached

			got := recorder.seen()

			require.Len(t, got, tt.wantCount)

			for i := 1; i < len(got); i++ {
				assert.True(t, got[i].After(got[i-1]), "the deadline of write %d is later than the one before", i)
			}
		})
	}
}

// The handler ends when its client goes away, with the interval of the pings it was given, or the default one when
// that is zero, and also when a ping can not be written.
func TestWSFlagChange_Handler_ends(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		interval   time.Duration
		failWrites bool
	}{
		{name: "a short interval", interval: time.Millisecond},
		{name: "a ping that cannot be written", interval: time.Millisecond, failWrites: true},
		{name: "a zero interval uses the default", interval: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			recorder := &deadlineRecorder{reached: make(chan struct{}), want: -1, failWrites: tt.failWrites}
			conn, finished := wsServer(t, svc, recorder, semaphore.WithPingInterval(tt.interval))

			require.NoError(t, conn.Close())
			<-finished
		})
	}
}

// cleanupContext is the bound of the wait for the connections to close.
func cleanupContext(tb testing.TB) context.Context {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), 5*time.Second)
	tb.Cleanup(cancel)

	return ctx
}
