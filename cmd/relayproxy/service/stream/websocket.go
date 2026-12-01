package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/blackbirdworks/semaphore/notifier"
)

// WebsocketQueueDepth is the number of broadcasts that may wait for one websocket client. A message is a diff, so it
// can be neither merged with the next one nor skipped: a client that has this many messages waiting is closed, and it
// fetches the state again when it reconnects.
const WebsocketQueueDepth = 64

// DefaultWebsocketWriters is the number of goroutines that write the broadcasts to the websocket clients. A write is
// blocking network I/O, not CPU work, and a client that does not read holds its writer until the write timeout: the
// pool is much larger than the number of cores for that reason, and it is a constant, not a goroutine per client.
const DefaultWebsocketWriters = 64

// WebsocketConnector is an interface to be able to mock websocket.Conn.
type WebsocketConnector interface {
	// WritePrepared sends msg to the client and fails when the client does not take it within timeout. The service
	// never calls it twice at the same time for one connection.
	WritePrepared(msg *websocket.PreparedMessage, timeout time.Duration) error
	// Close closes the connection: the service does it when the access of the client ends or a write is stuck.
	Close() error
}

// WebsocketStats are the counters of the broadcast to the websocket clients, since the service started.
type WebsocketStats struct {
	// Writes are the messages that clients took.
	Writes uint64
	// WriteTimeouts are the writes that did not end within the write timeout; the client was closed.
	WriteTimeouts uint64
	// WriteErrors are the writes that failed for another reason than the timeout; the client was closed.
	WriteErrors uint64
	// QueueFull are the clients closed because [WebsocketQueueDepth] messages were waiting for them.
	QueueFull uint64
	// Pending is the number of messages queued for a client or being written now.
	Pending int64
	// Writers is the number of writer goroutines alive; it never exceeds the size of the pool.
	Writers int
}

// KeyedWebsocketService is what a websocket service does for the connections that authenticated with an API key.
type KeyedWebsocketService interface {
	// RegisterKeyed is Register for a connection that authenticated with an API key: the service keeps an identifier of
	// the key (never the key), so that [WebsocketService.DisconnectRevoked] can close the connection when the key does
	// not route to the flag set anymore. The connection is inactive: it receives nothing until
	// [WebsocketService.Activate]. The caller checks the key again between the two, so that a key that was revoked by a
	// swap that ran before the registration never receives a change.
	RegisterKeyed(c WebsocketConnector, flagsetName, apiKey string)
	// Activate makes a connection of RegisterKeyed receive the changes of its flag set. It returns false when the
	// connection is not waiting anymore (its key was revoked or it left): the caller ends the connection.
	Activate(c WebsocketConnector) bool
	// DisconnectRevoked takes out of the list, before it returns, the connections whose key is not in routes anymore or
	// routes to another flag set than the one of the connection, and returns what closes them: the caller runs it away
	// from the swap, a close can take time. Connections without a key are not touched.
	DisconnectRevoked(routes KeyRoutes) []func()
}

// WebsocketService is the service interface that handle the websocket connections
// This service is able to broadcast a notification to all the open websockets.
type WebsocketService interface {
	KeyedWebsocketService

	// Register is adding the connection to the list of open connection of the flagset.
	Register(c WebsocketConnector, flagsetName string)
	// RegisterAnonymous is Register for a connection that has no API key: the flag set is the public flag set of
	// the relay, and [WebsocketService.DisconnectAnonymous] closes the connection when it is not anymore.
	RegisterAnonymous(c WebsocketConnector, flagsetName string)
	// DisconnectAnonymous closes the connections without a key whose flag set is not keep; an empty keep closes all
	// of them. A connection with a key is never touched.
	DisconnectAnonymous(keep string)
	// Deregister is removing the connection from the list of open connection.
	Deregister(c WebsocketConnector)
	// Connections is the number of open connections.
	Connections() int
	// BroadcastFlagChanges is sending the diff cache struct to the clients of the flagset.
	BroadcastFlagChanges(flagsetName string, diff notifier.DiffCache)
	// Stats returns the counters of the broadcast.
	Stats() WebsocketStats
	// Close stops the writers and closes all open connections.
	Close()
	// WaitForCleanup waits for all connections to be properly closed
	WaitForCleanup(timeout time.Duration) error
}

// runqCompact is the number of served entries after which the run queue is moved to the front of its array.
const runqCompact = 1024

// wsClient is a connected websocket client: the connection and the messages that wait for it. The queue is a ring
// of fixed size, so a broadcast to the client allocates nothing.
type wsClient struct {
	queue   [WebsocketQueueDepth]*websocket.PreparedMessage
	conn    WebsocketConnector
	flagset string
	head    int
	size    int
	mu      sync.Mutex
	// scheduled is set while the client is in the run queue or a writer serves it: it is there at most once, so
	// the writes to one connection are serial and in the order of the broadcasts.
	scheduled bool
	// writing is set while a writer is inside the write to the connection.
	writing bool
	// dead is set when the client left or was closed: what waits for it is dropped.
	dead bool
	// closeRequested asks a writer to close the connection (the shutdown does).
	closeRequested bool
}

// WebsocketServiceImpl is the implementation of the interface.
//
// A broadcast encodes the message once and frames it once (a [websocket.PreparedMessage]), puts it in the queue of
// every client of the flag set and returns: it never waits for a client. A fixed pool of writers takes the clients
// that have messages, one message at a time, each write under the write timeout. A client whose write fails or times
// out, or that has [WebsocketQueueDepth] messages waiting, is closed and removed: it reconnects, which is the
// recovery of the protocol.
type WebsocketServiceImpl struct {
	clients   map[WebsocketConnector]*wsClient
	anonymous map[WebsocketConnector]struct{}
	keyed     map[WebsocketConnector]uint64
	// inactive is the flag set of the connections that registered with a key and wait for Activate: they are in keyed,
	// so a revocation reaches them, and not in clients, so no broadcast does.
	inactive map[WebsocketConnector]string
	mutex    *sync.RWMutex
	closed   chan struct{}
	log      *slog.Logger
	// ready wakes a writer; runMu guards the run queue, the writer count and the stop flag.
	ready *sync.Cond
	// waiters are the callers of WaitIdle, guarded by idleMu.
	waiters []chan struct{}
	runq    []*wsClient
	writers sync.WaitGroup
	// started is the number of writers alive, idle the ones that wait for work. The writers start when there is
	// work, up to maxWriters, so a service that never broadcasts has none.
	started            int
	writes             atomic.Uint64
	idle               int
	writeTimeout       time.Duration
	queueFull          atomic.Uint64
	maxWriters         int
	writeErrors        atomic.Uint64
	pending            atomic.Int64
	timeouts           atomic.Uint64
	hasher             keyHasher
	runHead            int
	closeOnce          sync.Once
	idleMu             sync.Mutex
	runMu              sync.Mutex
	stopped            bool
	includeFlagDetails bool
}

// NewWebsocketService is a constructor to create a new WebsocketServiceImpl.
func NewWebsocketService(opts ...Option) *WebsocketServiceImpl {
	streamOpts := newOptions(opts...)

	svc := &WebsocketServiceImpl{
		clients:            map[WebsocketConnector]*wsClient{},
		anonymous:          map[WebsocketConnector]struct{}{},
		keyed:              map[WebsocketConnector]uint64{},
		inactive:           map[WebsocketConnector]string{},
		hasher:             newKeyHasher(),
		mutex:              &sync.RWMutex{},
		closed:             make(chan struct{}),
		log:                streamOpts.log,
		maxWriters:         streamOpts.websocketWriters,
		includeFlagDetails: streamOpts.includeFlagDetails,
		writeTimeout:       streamOpts.writeTimeout,
	}
	svc.ready = sync.NewCond(&svc.runMu)

	return svc
}

// BroadcastFlagChanges sends the diff to all the open connections of the flag set and returns at once: the message is
// encoded and framed once and queued for every client, and the writers send it. A client that has
// [WebsocketQueueDepth] messages waiting is closed and removed; the others still get the change.
func (w *WebsocketServiceImpl) BroadcastFlagChanges(flagsetName string, diff notifier.DiffCache) {
	if !w.hasClient(flagsetName) {
		return
	}

	msg, err := prepare(flagChangePayload(diff, w.includeFlagDetails))
	if err != nil {
		w.log.LogAttrs(context.Background(), slog.LevelError, "encoding a flag change for the websocket clients",
			slog.String("error", err.Error()))

		return
	}

	var slow []*wsClient

	w.mutex.RLock()

	for _, client := range w.clients {
		if client.flagset == flagsetName && !w.enqueue(client, msg) {
			slow = append(slow, client)
		}
	}

	w.mutex.RUnlock()

	for _, client := range slow {
		w.queueFull.Add(1)
		w.log.LogAttrs(context.Background(), slog.LevelDebug, "closing a websocket client that does not keep up")
		w.dropClient(client)
	}
}

// prepare encodes the payload as [websocket.Conn.WriteJSON] does (the JSON encoder of the standard library, which ends
// the value with a newline) and frames it once for all the clients.
func prepare(payload any) (*websocket.PreparedMessage, error) {
	var buf bytes.Buffer

	err := json.NewEncoder(&buf).Encode(payload)
	if err != nil {
		return nil, fmt.Errorf("encoding the websocket message: %w", err)
	}

	msg, err := websocket.NewPreparedMessage(websocket.TextMessage, buf.Bytes())
	if err != nil {
		return nil, fmt.Errorf("framing the websocket message: %w", err)
	}

	return msg, nil
}

func isTimeout(err error) bool {
	var netErr net.Error

	return errors.As(err, &netErr) && netErr.Timeout()
}

// WaitIdle waits until no message is queued or being written, or ctx ends.
func (w *WebsocketServiceImpl) WaitIdle(ctx context.Context) error {
	w.idleMu.Lock()

	if w.pending.Load() == 0 {
		w.idleMu.Unlock()

		return nil
	}

	waiter := make(chan struct{})
	w.waiters = append(w.waiters, waiter)

	w.idleMu.Unlock()

	select {
	case <-waiter:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for the websocket writers: %w", ctx.Err())
	}
}

// Stats returns the counters of the broadcast.
func (w *WebsocketServiceImpl) Stats() WebsocketStats {
	return WebsocketStats{
		Writes:        w.writes.Load(),
		WriteTimeouts: w.timeouts.Load(),
		WriteErrors:   w.writeErrors.Load(),
		QueueFull:     w.queueFull.Load(),
		Pending:       w.pending.Load(),
		Writers:       w.liveWriters(),
	}
}

// Register is adding the connection to the list of open connection of the flagset.
func (w *WebsocketServiceImpl) Register(c WebsocketConnector, flagsetName string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	w.clients[c] = &wsClient{conn: c, flagset: flagsetName}
}

// RegisterAnonymous is Register for a connection that has no API key.
func (w *WebsocketServiceImpl) RegisterAnonymous(c WebsocketConnector, flagsetName string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	w.clients[c] = &wsClient{conn: c, flagset: flagsetName}
	w.anonymous[c] = struct{}{}
}

// RegisterKeyed is Register for a connection that has an API key.
func (w *WebsocketServiceImpl) RegisterKeyed(conn WebsocketConnector, flagsetName, apiKey string) {
	id := w.hasher.id(apiKey)

	w.mutex.Lock()
	defer w.mutex.Unlock()

	w.inactive[conn] = flagsetName
	w.keyed[conn] = id
}

// Activate puts a connection that waited into the list the broadcasts read.
func (w *WebsocketServiceImpl) Activate(conn WebsocketConnector) bool {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	flagsetName, waiting := w.inactive[conn]
	if !waiting {
		return false
	}

	delete(w.inactive, conn)

	w.clients[conn] = &wsClient{conn: conn, flagset: flagsetName}

	return true
}

// DisconnectRevoked takes the connections of the keys that do not route to their flag set anymore out of the list, and
// returns the closes. Nothing is written to a socket under the lock, and a service with no keyed connection does not
// read the routes.
func (w *WebsocketServiceImpl) DisconnectRevoked(routes KeyRoutes) []func() {
	w.mutex.RLock()
	keyed := len(w.keyed) > 0
	w.mutex.RUnlock()

	if !keyed {
		return nil
	}

	live := w.hasher.liveIDs(routes)

	w.mutex.Lock()

	var (
		closers []func()
		retired []*wsClient
	)

	for conn, id := range w.keyed {
		flagsetName, waiting := w.inactive[conn]

		client := w.clients[conn]
		if !waiting {
			flagsetName = client.flagset
		}

		if set, ok := live[id]; ok && set == flagsetName {
			continue
		}

		if client != nil {
			retired = append(retired, client)
		}

		delete(w.clients, conn)
		delete(w.inactive, conn)
		delete(w.keyed, conn)

		closers = append(closers, func() { closeConn(conn) })
	}

	w.mutex.Unlock()

	for _, client := range retired {
		w.retire(client)
	}

	return closers
}

func closeConn(conn WebsocketConnector) {
	_ = conn.Close()
}

// DisconnectAnonymous closes the connections without a key whose flag set is not keep. They are out of the list
// before it returns, so no change reaches them anymore.
func (w *WebsocketServiceImpl) DisconnectAnonymous(keep string) {
	w.mutex.Lock()

	var revoked []*wsClient

	for conn := range w.anonymous {
		client := w.clients[conn]
		if client.flagset != keep || keep == "" {
			revoked = append(revoked, client)

			delete(w.clients, conn)
			delete(w.anonymous, conn)
		}
	}

	w.mutex.Unlock()

	for _, client := range revoked {
		w.retire(client)

		_ = client.conn.Close()
	}
}

// Deregister is removing the connection from the list of open connection.
func (w *WebsocketServiceImpl) Deregister(conn WebsocketConnector) {
	w.mutex.Lock()

	client := w.clients[conn]

	delete(w.clients, conn)
	delete(w.anonymous, conn)
	delete(w.keyed, conn)
	delete(w.inactive, conn)

	w.mutex.Unlock()

	if client != nil {
		w.retire(client)
	}
}

// Connections is the number of open connections.
func (w *WebsocketServiceImpl) Connections() int {
	w.mutex.RLock()
	defer w.mutex.RUnlock()

	return len(w.clients)
}

// Close removes all open connections, stops the writers and closes the connections: a connection that a writer is
// writing to is closed at once (it ends the write), the others by the writers, so that the close of many connections
// is not serial. The messages that wait are dropped. It returns when the writers ended.
func (w *WebsocketServiceImpl) Close() {
	w.closeOnce.Do(w.shutdown)
}

// WaitForCleanup waits for all connections to be properly closed.
func (w *WebsocketServiceImpl) WaitForCleanup(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	select {
	case <-w.closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for the cleanup of the websocket connections: %w", ctx.Err())
	}
}

func (w *WebsocketServiceImpl) hasClient(flagsetName string) bool {
	w.mutex.RLock()
	defer w.mutex.RUnlock()

	for _, client := range w.clients {
		if client.flagset == flagsetName {
			return true
		}
	}

	return false
}

// enqueue puts msg in the queue of the client and schedules a writer. It reports false when the queue is full. It
// never blocks on the connection.
func (w *WebsocketServiceImpl) enqueue(client *wsClient, msg *websocket.PreparedMessage) bool {
	client.mu.Lock()

	if client.dead {
		client.mu.Unlock()

		return true
	}

	if client.size == WebsocketQueueDepth {
		client.mu.Unlock()

		return false
	}

	client.queue[(client.head+client.size)%WebsocketQueueDepth] = msg
	client.size++

	schedule := !client.scheduled
	client.scheduled = true

	client.mu.Unlock()

	w.pending.Add(1)

	if schedule {
		w.schedule(client)
	}

	return true
}

// schedule puts the client in the run queue and wakes a writer, or starts one while the pool is not full.
func (w *WebsocketServiceImpl) schedule(client *wsClient) {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	if w.stopped {
		return
	}

	w.runq = append(w.runq, client)

	switch {
	case w.idle > 0:
		w.ready.Signal()
	case w.started < w.maxWriters:
		w.started++

		w.writers.Add(1)

		go w.writer()
	}
}

// next returns the next client to serve, waiting for one; nil when the service stopped and nothing is left to do.
func (w *WebsocketServiceImpl) next() *wsClient {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	for w.runHead == len(w.runq) {
		if w.stopped {
			return nil
		}

		w.runq = w.runq[:0]
		w.runHead = 0

		w.idle++
		w.ready.Wait()

		w.idle--
	}

	client := w.runq[w.runHead]
	w.runq[w.runHead] = nil
	w.runHead++

	// under a steady load the queue is never empty: move what is left to the front now and then
	if w.runHead >= runqCompact && w.runHead*2 >= len(w.runq) {
		w.runq = w.runq[:copy(w.runq, w.runq[w.runHead:])]
		w.runHead = 0
	}

	return client
}

// writer is one goroutine of the pool.
func (w *WebsocketServiceImpl) writer() {
	defer w.writers.Done()
	defer w.writerEnded()

	for {
		client := w.next()
		if client == nil {
			return
		}

		w.serve(client)
	}
}

func (w *WebsocketServiceImpl) writerEnded() {
	w.runMu.Lock()
	w.started--
	w.runMu.Unlock()
}

// serve writes one message of the client, then puts it back in the run queue when more wait: the clients take turns.
func (w *WebsocketServiceImpl) serve(client *wsClient) {
	client.mu.Lock()

	if client.closeRequested {
		client.scheduled = false
		client.dead = true
		client.mu.Unlock()

		_ = client.conn.Close()

		return
	}

	if client.dead || client.size == 0 {
		client.scheduled = false
		client.mu.Unlock()

		return
	}

	msg := client.queue[client.head]
	client.queue[client.head] = nil
	client.head = (client.head + 1) % WebsocketQueueDepth
	client.size--
	client.writing = true

	client.mu.Unlock()

	err := client.conn.WritePrepared(msg, w.writeTimeout)

	client.mu.Lock()
	client.writing = false
	gone := client.dead
	again := (client.size > 0 || client.closeRequested) && !gone

	if !again {
		client.scheduled = false
	}

	client.mu.Unlock()

	// the slow client is out before the message counts as done: whoever waits for the idle service sees the close
	failed := w.settle(client, err, gone)

	w.done(1)

	if again && !failed {
		w.schedule(client)
	}
}

// settle counts the end of a write and closes the client when the write failed; it reports whether the client was
// closed or is gone.
func (w *WebsocketServiceImpl) settle(client *wsClient, err error, gone bool) bool {
	switch {
	case err == nil:
		w.writes.Add(1)

		return false
	case gone:
		// the client left or was closed while the write ran: the failure is the end of it, not a slow client
		return true
	case errors.Is(err, os.ErrDeadlineExceeded) || isTimeout(err):
		w.timeouts.Add(1)
	default:
		w.writeErrors.Add(1)
	}

	w.dropClient(client)

	return true
}

// done takes n messages out of the pending count and tells the waiters when none is left.
func (w *WebsocketServiceImpl) done(n int64) {
	if n == 0 || w.pending.Add(-n) != 0 {
		return
	}

	w.idleMu.Lock()
	defer w.idleMu.Unlock()

	for _, waiter := range w.waiters {
		close(waiter)
	}

	w.waiters = nil
}

// dropClient removes a client from the service, drops the messages that wait for it and closes its connection.
func (w *WebsocketServiceImpl) dropClient(client *wsClient) {
	w.Deregister(client.conn)

	_ = client.conn.Close()
}

// retire marks a client that left: the messages that wait for it are dropped.
func (w *WebsocketServiceImpl) retire(client *wsClient) {
	client.mu.Lock()
	dropped := client.size
	client.dead = true
	client.size = 0
	clear(client.queue[:])
	client.mu.Unlock()

	w.done(int64(dropped))
}

func (w *WebsocketServiceImpl) liveWriters() int {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	return w.started
}

func (w *WebsocketServiceImpl) shutdown() {
	w.mutex.Lock()

	clients := make([]*wsClient, 0, len(w.clients))
	for _, client := range w.clients {
		clients = append(clients, client)
	}

	clear(w.clients)
	clear(w.anonymous)
	clear(w.keyed)
	clear(w.inactive)

	w.mutex.Unlock()

	var inline []*wsClient

	for _, client := range clients {
		w.retire(client)

		client.mu.Lock()
		client.closeRequested = true
		busy := client.writing
		queue := !client.scheduled
		client.scheduled = true
		client.mu.Unlock()

		switch {
		case busy:
			inline = append(inline, client)
		case queue:
			w.pushClose(client)
		}
	}

	for _, client := range inline {
		_ = client.conn.Close()
	}

	w.runMu.Lock()
	w.stopped = true
	w.ready.Broadcast()
	w.runMu.Unlock()

	w.writers.Wait()

	close(w.closed)
}

// pushClose puts a client whose connection must be closed in the run queue, and starts a writer for it when the pool
// has room.
func (w *WebsocketServiceImpl) pushClose(client *wsClient) {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	w.runq = append(w.runq, client)

	switch {
	case w.idle > 0:
		w.ready.Signal()
	case w.started < w.maxWriters:
		w.started++

		w.writers.Add(1)

		go w.writer()
	}
}
