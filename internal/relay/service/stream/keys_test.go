package stream_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	keyOne    = "key-one"
	keyTwo    = "key-two"
	keyThree  = "key-three"
	keyNewOne = "key-one-rotated"
	setOne    = "set-one"
	setTwo    = "set-two"
	connOne   = "one"
	connTwo   = "two"
	connThree = "three"
)

var errBlockedWrite = errors.New("the write deadline passed")

// revocation is a change of the keys of the runtime: the keys that route to a flag set after it, and the clients (by
// name) that must be disconnected.
type revocation struct {
	routes      map[string]string
	name        string
	wantRevoked []string
}

// sseClient reads a stream of the service: the data lines it gets, and the end of its body.
type sseClient struct {
	lines chan string
	ended chan struct{}
}

// blockedResponse is a response whose writes wait for the network: a write returns only when its write deadline is
// reached, the way a client that does not read holds a connection.
type blockedResponse struct {
	header   http.Header
	deadline chan time.Time
	entered  chan struct{}
	armed    chan struct{}
	set      chan time.Time
	once     sync.Once
	armOnce  sync.Once
}

// deadlineResponse records the write deadlines set on a response, in order. A muted response drops them: the
// revocation that reached the response of a handler that had already returned.
type deadlineResponse struct {
	*httptest.ResponseRecorder

	deadlines []time.Time
	mu        sync.Mutex
	muted     bool
}

// deadlineLog records the write deadlines that a stream sets on its response, and passes them on.
type deadlineLog struct {
	http.ResponseWriter

	deadlines []time.Time
	mu        sync.Mutex
}

// revocations are the cases of both services. The clients: connOne (keyOne, flag set setOne), connTwo (keyTwo,
// setOne) and connThree (keyThree, setTwo).
func revocations() []revocation {
	return []revocation{
		{
			name:        "nothing changed",
			routes:      map[string]string{keyOne: setOne, keyTwo: setOne, keyThree: setTwo},
			wantRevoked: nil,
		},
		{
			name:        "a key is removed, the other keys of its flag set are not touched",
			routes:      map[string]string{keyTwo: setOne, keyThree: setTwo},
			wantRevoked: []string{connOne},
		},
		{
			name:        "a flag set is withdrawn",
			routes:      map[string]string{keyThree: setTwo},
			wantRevoked: []string{connOne, connTwo},
		},
		{
			name:        "a rotation with an overlap disconnects nobody",
			routes:      map[string]string{keyOne: setOne, keyNewOne: setOne, keyTwo: setOne, keyThree: setTwo},
			wantRevoked: nil,
		},
		{
			name:        "the rotation ends: the old key goes",
			routes:      map[string]string{keyNewOne: setOne, keyTwo: setOne, keyThree: setTwo},
			wantRevoked: []string{connOne},
		},
		{
			name:        "a key that moved to another flag set goes",
			routes:      map[string]string{keyOne: setTwo, keyTwo: setOne, keyThree: setTwo},
			wantRevoked: []string{connOne},
		},
	}
}

// registerActive registers a connection with a key and activates it, as the handler does after its second check.
func registerActive(tb testing.TB, svc *stream.WebsocketBroker, conn stream.WebsocketConnector, set, key string) {
	tb.Helper()

	svc.RegisterKeyed(conn, set, key)
	require.True(tb, svc.Activate(conn))
	svc.Baseline(conn, 0)
}

func routesOf(routes map[string]string) stream.KeyRoutes {
	return func(yield func(string, string) bool) {
		for key, set := range routes {
			if !yield(key, set) {
				return
			}
		}
	}
}

// DisconnectRevoked takes the connections whose key does not route to their flag set out of the list at once, hands
// back what closes them, and touches no other connection: not the other keys, not the connections without a key.
func TestWebsocketDisconnectRevoked(t *testing.T) {
	t.Parallel()

	for _, tt := range revocations() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			conns := map[string]*closableConn{
				connOne: {}, connTwo: {}, connThree: {}, "anonymous": {}, "unkeyed": {},
			}
			registerActive(t, svc, conns[connOne], setOne, keyOne)
			registerActive(t, svc, conns[connTwo], setOne, keyTwo)
			registerActive(t, svc, conns[connThree], setTwo, keyThree)
			svc.RegisterAnonymous(conns["anonymous"], setOne)
			svc.Baseline(conns["anonymous"], 0)
			svc.Register(conns["unkeyed"], setOne)

			closers := svc.DisconnectRevoked(routesOf(tt.routes))

			assert.Len(t, closers, len(tt.wantRevoked), "one close per revoked connection")
			assert.Equal(t, 5-len(tt.wantRevoked), svc.Connections(), "the revoked are out of the list")

			for name, conn := range conns {
				_, closed := conn.counts()
				assert.Zero(t, closed, "%s: nothing is closed before the caller runs the closes", name)
			}

			for _, closeOne := range closers {
				closeOne()
			}

			svc.BroadcastFlagChanges(setOne, notifier.DiffCache{})
			waitIdle(t, svc)

			for name, conn := range conns {
				writes, closed := conn.counts()
				revoked := contains(tt.wantRevoked, name)

				assert.Equal(t, boolInt(revoked), closed, "%s: closed", name)
				assert.Equal(
					t,
					boolInt(!revoked && name != connThree),
					writes,
					"%s: a revoked client gets nothing",
					name,
				)
			}
		})
	}
}

func contains(list []string, name string) bool {
	return slices.Contains(list, name)
}

func boolInt(value bool) int {
	if value {
		return 1
	}

	return 0
}

// A service with no connection that has a key does not read the routes, and a deregistered connection is not revoked.
func TestWebsocketDisconnectRevokedWithoutKeyedConnections(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	svc.Register(&closableConn{}, setOne)

	read := false
	routes := func(func(string, string) bool) { read = true }

	assert.Empty(t, svc.DisconnectRevoked(routes))
	assert.False(t, read, "the routes are not read when no connection has a key")

	gone := &closableConn{}
	registerActive(t, svc, gone, setOne, keyOne)
	svc.Deregister(gone)

	assert.Empty(t, svc.DisconnectRevoked(routesOf(nil)), "a connection that left is not revoked a second time")
}

// DisconnectRevoked ends the streams of the clients whose key does not route to their flag set, and only those: the
// other clients of the flag sets keep their stream and get the next change.
func TestSSEDisconnectRevoked(t *testing.T) {
	t.Parallel()

	for _, tt := range revocations() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewSSEBroker()

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			subscribed := make(chan string, 8)

			svc.SetOnSubscribe(func(id string) { subscribed <- id })

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				svc.ServeKeyed(w, r, r.URL.Query().Get("key"), func() bool { return true })
			}))
			t.Cleanup(srv.Close)

			clients := map[string]*sseClient{}

			for name, conn := range map[string][2]string{
				connOne: {keyOne, setOne}, connTwo: {keyTwo, setOne}, connThree: {keyThree, setTwo},
			} {
				clients[name] = connectSSE(t, srv.URL, conn[0], conn[1])
			}

			for range 3 {
				select {
				case <-subscribed:
				case <-budget(t).Done():
					require.FailNow(t, "a client did not subscribe")
				}
			}

			svc.DisconnectRevoked(routesOf(tt.routes))

			awaitEnded(t, clients, tt.wantRevoked)

			require.Eventually(t, func() bool { return svc.Connections() == 3-len(tt.wantRevoked) }, anonBound,
				5*time.Millisecond, "the revoked streams are released")

			// a change after the revocation: the clients that are still valid get it, the revoked ones are gone
			require.NoError(t, svc.BroadcastFlagChanges(setOne, notifier.DiffCache{}))
			require.NoError(t, svc.BroadcastFlagChanges(setTwo, notifier.DiffCache{}))

			awaitChange(t, clients, tt.wantRevoked)
		})
	}
}

// awaitEnded waits for the end of the streams of the revoked clients.
func awaitEnded(t *testing.T, clients map[string]*sseClient, revoked []string) {
	t.Helper()

	for name, client := range clients {
		if !contains(revoked, name) {
			continue
		}

		select {
		case <-client.ended:
		case <-budget(t).Done():
			assert.Fail(t, "the stream of a revoked client did not end", name)
		}
	}
}

// awaitChange waits for the change on every client that is still valid.
func awaitChange(t *testing.T, clients map[string]*sseClient, revoked []string) {
	t.Helper()

	for name, client := range clients {
		if contains(revoked, name) {
			continue
		}

		select {
		case line := <-client.lines:
			assert.Contains(t, line, "refetchEvaluation", name)
		case <-client.ended:
			assert.Fail(t, "the stream of a client that is still valid ended", name)
		case <-budget(t).Done():
			assert.Fail(t, "the client that is still valid did not get the change", name)
		}
	}
}

// scanDataLines sends the data lines of the stream to the client, and ends the client when the stream ends.
func scanDataLines(body io.Reader, client *sseClient) {
	defer close(client.ended)

	scanner := bufio.NewScanner(body)
	for scanner.Scan() {
		if line := scanner.Text(); strings.HasPrefix(line, "data:") {
			client.lines <- line
		}
	}
}

func connectSSE(t *testing.T, base, key, set string) *sseClient {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"?stream="+set+"&key="+key, http.NoBody)
	require.NoError(t, err)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = resp.Body.Close() })

	client := &sseClient{lines: make(chan string, 8), ended: make(chan struct{})}

	go func() {
		defer close(client.ended)

		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if line := scanner.Text(); strings.HasPrefix(line, "data:") {
				client.lines <- line
			}
		}
	}()

	return client
}

// The SSE stream is still one per flag set: a client with a key and a client without share the publication, and
// revoking the keys does not change what a change costs.
func TestSSEServeKeyedRefusesAKeyRevokedWhileItRegisters(t *testing.T) {
	t.Parallel()

	svc := stream.NewSSEBroker()

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	recorder := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?stream="+setOne, http.NoBody)

	svc.ServeKeyed(recorder, req, keyOne, func() bool { return false })

	assert.Zero(t, svc.Connections())
	assert.Equal(t, http.StatusUnauthorized, recorder.Code, "the client is told, never an implicit 200")
	assert.NotContains(t, recorder.Header().Get("Content-Type"), "text/event-stream")
	assert.NotContains(
		t,
		recorder.Body.String(),
		": connected",
		"no stream is started for a key that is not valid anymore",
	)
}

// A connection that registered with a key is written nothing until it has its baseline (the changes that come meanwhile
// wait for it), and a revocation reaches it while it waits: a key that a swap revoked before the registration never
// gets a change, whatever the order of the events.
func TestWebsocketKeyedConnectionReceivesNothingUntilActivated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// what happens to the connection after the registration and a first change
		revoke, leave, activate bool
		wantActivated           bool
		wantWrites              int
		wantClosed              int
		wantPending             int64
	}{
		{name: "waiting: no change reaches it", wantPending: 2},
		{
			name:          "activated: it gets the change that waited and the next",
			activate:      true,
			wantActivated: true,
			wantWrites:    2,
		},
		{name: "revoked while it waits: it never gets one and is closed", revoke: true, activate: true, wantClosed: 1},
		{name: "left while it waits: it can not be activated", leave: true, activate: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			conn := &closableConn{}
			svc.RegisterKeyed(conn, setOne, keyOne)

			// a change while it waits: the diff of a private flag must not reach it, it waits for the baseline
			svc.BroadcastFlagChanges(setOne, notifier.DiffCache{})

			writes, _ := conn.counts()
			require.Zero(t, writes, "nothing is written to a connection that waits")
			require.Equal(t, int64(1), svc.Stats().Pending, "the change waits for the baseline")

			switch {
			case tt.revoke:
				for _, closeOne := range svc.DisconnectRevoked(routesOf(nil)) {
					closeOne()
				}
			case tt.leave:
				svc.Deregister(conn)
			}

			activated := tt.activate && svc.Activate(conn)
			if activated {
				svc.Baseline(conn, 0)
			}

			svc.BroadcastFlagChanges(setOne, notifier.DiffCache{})

			if tt.wantPending == 0 {
				waitIdle(t, svc)
			}

			assert.Equal(t, tt.wantPending, svc.Stats().Pending)

			writes, closed := conn.counts()

			assert.Equal(t, tt.wantActivated, activated)
			assert.Equal(t, tt.wantWrites, writes)
			assert.Equal(t, tt.wantClosed, closed)
		})
	}
}

func newBlockedResponse() *blockedResponse {
	return &blockedResponse{
		header: http.Header{}, deadline: make(chan time.Time, 64), entered: make(chan struct{}),
		armed: make(chan struct{}), set: make(chan time.Time, 64),
	}
}

func (b *blockedResponse) Header() http.Header { return b.header }

func (*blockedResponse) WriteHeader(int) {}

// Write blocks until a deadline in the past is set, as a write on a full socket ends when its deadline passes.
func (b *blockedResponse) Write(data []byte) (int, error) {
	b.once.Do(func() { close(b.entered) })

	for deadline := range b.set {
		// the deadline of a revocation is in the past: any other deadline is a write that may go on
		if deadline.Unix() <= 1 {
			return 0, errBlockedWrite
		}

		b.armOnce.Do(func() { close(b.armed) })
	}

	return len(data), nil
}

func (*blockedResponse) Flush() {}

//nolint:unparam // the SetWriteDeadline of a response
func (b *blockedResponse) SetWriteDeadline(deadline time.Time) error {
	b.set <- deadline

	return nil
}

// An SSE stream whose client does not read ends when its key is revoked, and does not wait for the network: the
// revocation sets an immediate write deadline. Every write of a stream sets a deadline of its own first.
func TestSSEBlockedWriteEndsAtRevocation(t *testing.T) {
	t.Parallel()

	svc := stream.NewSSEBroker()

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	subscribed := make(chan string, 1)

	svc.SetOnSubscribe(func(id string) { subscribed <- id })

	response := newBlockedResponse()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?stream="+setOne, http.NoBody)
	served := make(chan struct{})

	go func() {
		defer close(served)

		svc.ServeKeyed(response, req, keyOne, func() bool { return true })
	}()

	// the first write of the stream (the connected comment) is the one that blocks: the client does not read
	select {
	case <-response.entered:
	case <-budget(t).Done():
		require.FailNow(t, "the stream did not write")
	}

	svc.DisconnectRevoked(routesOf(nil))

	select {
	case <-served:
	case <-budget(t).Done():
		require.FailNow(t, "the stream of the revoked client did not end while its write was blocked")
	}

	assert.Zero(t, svc.Connections())

	select {
	case <-response.armed:
	default:
		assert.Fail(t, "the write of the stream had no deadline of its own")
	}
}

func (d *deadlineResponse) SetWriteDeadline(deadline time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.muted {
		d.deadlines = append(d.deadlines, deadline)
	}

	return nil
}

func (d *deadlineResponse) mute(muted bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.muted = muted
}

func (d *deadlineResponse) last() time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()

	if len(d.deadlines) == 0 {
		return time.Time{}
	}

	return d.deadlines[len(d.deadlines)-1]
}

// The teardown of a stream (public flags withdrawn, key revoked, client left) always sets a write deadline: the server
// writes the last chunk after the handler returns, and a client that does not read must not hold the connection with
// it. A revoked stream gets the deadline of the revocation, any other the normal one.
func TestSSETeardownKeepsAWriteDeadline(t *testing.T) {
	t.Parallel()

	const timeout = 7 * time.Second

	now := time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC)
	revoked := time.Unix(1, 0)

	tests := []struct {
		wantDeadline time.Time
		teardown     func(*stream.SSEBroker)
		name         string
		streamID     string
		keyed        bool
		revokeFirst  bool
	}{
		{
			name: "public flags withdrawn", streamID: setOne,
			teardown: func(svc *stream.SSEBroker) { svc.DisconnectAnonymous("") }, wantDeadline: now.Add(timeout),
		},
		{
			name: "key revoked", streamID: setOne, keyed: true,
			teardown:     func(svc *stream.SSEBroker) { svc.DisconnectRevoked(routesOf(nil)) },
			wantDeadline: revoked,
		},
		{
			name: "client left", streamID: setOne, keyed: true, wantDeadline: now.Add(timeout),
			teardown: func(*stream.SSEBroker) {},
		},
		{
			// the revocation is stored, and the handler returns before it reaches the response: the teardown is the
			// only one that can set the deadline
			name: "revoked, handler returned first", streamID: setOne, keyed: true, revokeFirst: true,
			wantDeadline: revoked,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewSSEBroker(
				stream.WithSSEHeartbeatInterval(0), stream.WithWriteTimeout(timeout),
				stream.WithClock(func() time.Time { return now }),
			)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			subscribed := make(chan string, 1)

			svc.SetOnSubscribe(func(id string) { subscribed <- id })

			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)

			response := &deadlineResponse{ResponseRecorder: httptest.NewRecorder()}
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/?stream="+tt.streamID, http.NoBody)
			served := make(chan struct{})

			go func() {
				defer close(served)

				if !tt.keyed {
					svc.ServeHTTP(response, req)

					return
				}

				svc.ServeKeyed(response, req, keyOne, func() bool {
					if tt.revokeFirst {
						response.mute(true)
						svc.DisconnectRevoked(routesOf(nil))
						response.mute(false)
					}

					return true
				})
			}()

			if !tt.revokeFirst {
				select {
				case <-subscribed:
				case <-budget(t).Done():
					require.FailNow(t, "the client did not subscribe")
				}

				tt.teardown(svc)
			}

			cancel()

			select {
			case <-served:
			case <-budget(t).Done():
				require.FailNow(t, "the stream did not end")
			}

			assert.Equal(t, tt.wantDeadline, response.last(), "the last write of the stream has this deadline")
		})
	}
}

func (d *deadlineLog) SetWriteDeadline(deadline time.Time) error {
	d.mu.Lock()
	d.deadlines = append(d.deadlines, deadline)
	d.mu.Unlock()

	err := http.NewResponseController(d.ResponseWriter).SetWriteDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set write deadline: %w", err)
	}

	return nil
}

func (d *deadlineLog) Unwrap() http.ResponseWriter { return d.ResponseWriter }

func (d *deadlineLog) log() []time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]time.Time(nil), d.deadlines...)
}

// A quiet stream is not reset between two events: the write deadline of a write is cleared once the write is done, so
// a stream that is idle for longer than the deadline still gets the next change. HTTP/2 resets a stream whose deadline
// expires, HTTP/1.1 does not care; both are served. The deadline is long: what is asserted is the sequence of the
// deadlines that the stream set (each one armed is cleared), not how long the stream was quiet.
func TestSSEQuietStreamKeepsItsConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		http2        bool
		wantProtocol int
	}{
		{name: "HTTP/1.1", http2: false, wantProtocol: 1},
		{name: "HTTP/2", http2: true, wantProtocol: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewSSEBroker(stream.WithWriteTimeout(time.Minute), stream.WithSSEHeartbeatInterval(0))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			subscribed := make(chan string, 1)
			finished := make(chan struct{})
			log := &deadlineLog{}

			svc.SetOnSubscribe(func(id string) { subscribed <- id })

			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(finished)

				log.ResponseWriter = w
				svc.ServeKeyed(log, r, keyOne, func() bool { return true })
			}))
			srv.EnableHTTP2 = tt.http2

			if tt.http2 {
				srv.StartTLS()
			} else {
				srv.Start()
			}

			t.Cleanup(srv.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"?stream="+setOne, http.NoBody)
			require.NoError(t, err)

			resp, err := srv.Client().Do(req)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = resp.Body.Close() })

			assert.Equal(t, tt.wantProtocol, resp.ProtoMajor)

			client := &sseClient{lines: make(chan string, 8), ended: make(chan struct{})}

			go scanDataLines(resp.Body, client)

			select {
			case <-subscribed:
			case <-client.ended:
				require.FailNow(t, "the stream ended before the client subscribed")
			}

			require.NoError(t, svc.BroadcastFlagChanges(setOne, notifier.DiffCache{}))

			select {
			case line := <-client.lines:
				assert.Contains(t, line, "refetchEvaluation")
			case <-client.ended:
				require.FailNow(t, "the quiet stream was reset")
			}

			require.NoError(t, resp.Body.Close())
			<-finished

			// every deadline that the stream armed was cleared by the next one: an armed deadline that is left
			// would reset a quiet HTTP/2 stream
			deadlines := log.log()
			require.NotEmpty(t, deadlines)

			assertDeadlinesAlternate(t, deadlines)
		})
	}
}

// assertDeadlinesAlternate checks that the deadlines are armed and cleared in turn, the armed one first.
func assertDeadlinesAlternate(t *testing.T, deadlines []time.Time) {
	t.Helper()

	for i, deadline := range deadlines {
		if i%2 == 1 {
			assert.True(t, deadline.IsZero(), "deadline %d clears the one before it", i)

			continue
		}

		assert.False(t, deadline.IsZero(), "deadline %d is armed", i)
	}
}

// DisconnectFlagSet removes every open websocket connection (keyed, anonymous, or unkeyed) of the named flag set.
func TestWebsocketBroker_DisconnectFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		targetSet       string
		wantClosers     int
		wantRemaining   int
		wantClosedSet1  int
		wantWritesSet1  int
		wantClosedOther int
		wantWritesOther int
	}{
		{
			name:            "matching flag set disconnects all clients of that set",
			targetSet:       setOne,
			wantClosers:     3,
			wantRemaining:   1,
			wantClosedSet1:  1,
			wantWritesSet1:  0,
			wantClosedOther: 0,
			wantWritesOther: 1,
		},
		{
			name:            "unknown flag set leaves every client connected",
			targetSet:       "absent",
			wantClosers:     0,
			wantRemaining:   4,
			wantClosedSet1:  0,
			wantWritesSet1:  1,
			wantClosedOther: 0,
			wantWritesOther: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			keyedOne := &closableConn{}
			anonOne := &closableConn{}
			unkeyedOne := &closableConn{}
			otherSet := &closableConn{}

			registerActive(t, svc, keyedOne, setOne, keyOne)
			svc.RegisterAnonymous(anonOne, setOne)
			svc.Baseline(anonOne, 0)
			svc.Register(unkeyedOne, setOne)
			registerActive(t, svc, otherSet, setTwo, keyThree)

			closers := svc.DisconnectFlagSet(tt.targetSet)
			assert.Len(t, closers, tt.wantClosers)
			assert.Equal(t, tt.wantRemaining, svc.Connections())

			for _, closeOne := range closers {
				closeOne()
			}

			svc.BroadcastFlagChanges(setOne, notifier.DiffCache{})
			svc.BroadcastFlagChanges(setTwo, notifier.DiffCache{})
			waitIdle(t, svc)

			for _, conn := range []*closableConn{keyedOne, anonOne, unkeyedOne} {
				writes, closed := conn.counts()
				assert.Equal(t, tt.wantWritesSet1, writes)
				assert.Equal(t, tt.wantClosedSet1, closed)
			}

			writes, closed := otherSet.counts()
			assert.Equal(t, tt.wantWritesOther, writes)
			assert.Equal(t, tt.wantClosedOther, closed)
		})
	}
}

// DisconnectFlagSet ends every open SSE stream (anonymous and keyed) of the named flag set and leaves others untouched.
func TestSSEBroker_DisconnectFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		targetSet     string
		wantEnded     []string
		wantRemaining int
	}{
		{
			name:          "matching flag set ends anonymous and keyed streams",
			targetSet:     setOne,
			wantEnded:     []string{"keyedClient", "anon"},
			wantRemaining: 1,
		},
		{
			name:          "unknown flag set leaves all streams open",
			targetSet:     "absent",
			wantEnded:     nil,
			wantRemaining: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewSSEBroker()

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			subscribed := make(chan string, 4)

			svc.SetOnSubscribe(func(id string) { subscribed <- id })

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if k := r.URL.Query().Get("key"); k != "" {
					svc.ServeKeyed(w, r, k, func() bool { return true })

					return
				}

				svc.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)

			clients := map[string]*sseClient{
				"keyedClient": connectSSE(t, srv.URL, keyOne, setOne),
				"anon":        connectSSE(t, srv.URL, "", setOne),
				"other":       connectSSE(t, srv.URL, keyThree, setTwo),
			}

			for range 3 {
				select {
				case <-subscribed:
				case <-budget(t).Done():
					require.FailNow(t, "a client did not subscribe")
				}
			}

			svc.DisconnectFlagSet(tt.targetSet)
			awaitEnded(t, clients, tt.wantEnded)

			require.Eventually(t, func() bool {
				return svc.Connections() == tt.wantRemaining
			}, anonBound, 5*time.Millisecond)
			require.NoError(t, svc.BroadcastFlagChanges(setOne, notifier.DiffCache{}))
			require.NoError(t, svc.BroadcastFlagChanges(setTwo, notifier.DiffCache{}))
			awaitChange(t, clients, tt.wantEnded)
		})
	}
}
