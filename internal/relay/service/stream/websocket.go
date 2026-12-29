package stream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// WebsocketQueueDepth is the number of broadcasts that may wait for one websocket client. A message is a diff, so it
// can be neither merged with the next one nor skipped: a client that has this many messages waiting is closed, and it
// fetches the state again when it reconnects.
const WebsocketQueueDepth = 64

// DefaultWebsocketWriters is the number of goroutines that write the broadcasts to the websocket clients. A write is
// blocking network I/O, not CPU work, and a client that does not read holds its writer until the write timeout: the
// pool is much larger than the number of cores for that reason, and it is a constant, not a goroutine per client.
const DefaultWebsocketWriters = 64

// flagsetCapShare is the part of the pool that one flag set may hold: a flag set holds at most a quarter of the writers
// (16 of 64), so the clients of one flag set that do not read cannot stall the others. With a quarter, four flag sets
// that all stall still leave the pool full, and a healthy flag set always finds a free writer unless the pool is
// shared by more than three stalled ones; a smaller share would slow a flag set with many healthy clients that has
// the pool to itself.
const flagsetCapShare = 4

const (
	// shrinkFactor is how many times longer than its clients the slice of a flag set may be before it is copied.
	shrinkFactor = 4
	// shrinkFloor is the length under which a slice is never copied: it is of the size of a few clients.
	shrinkFloor = 16
)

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
	// CapDeferred are the clients that waited for a writer because their flag set already held its share of the pool.
	CapDeferred uint64
	// Stale are the messages that were not written because the client already had a newer state: it connected at one
	// (see [WebsocketService.Baseline]), or a newer message was queued for it before.
	Stale uint64
	// QueueFull are the clients closed because [WebsocketQueueDepth] messages were waiting for them.
	QueueFull uint64
	// Pending is the number of messages queued for a client or being written now.
	Pending int64
	// Writers is the number of writer goroutines alive; it never exceeds the size of the pool.
	Writers int
	// FlagSets is the number of flag sets that have a client: a flag set without one is not kept. It is read apart
	// from the other fields, so under churn it may differ from [WebsocketService.Connections] for an instant.
	FlagSets int
	// IndexSlots is the room that the flag sets have for clients: the sum of the capacities of their slices. It is
	// read with FlagSets. A flag set that lost most of its clients gives its room back: the room of a flag set stays
	// within four times its clients, or within 64 slots when it has fewer than sixteen.
	IndexSlots int
	// Visited are the clients that broadcasts looked at: a broadcast looks at the clients of its own flag set only, so a
	// broadcast to a flag set of n clients adds n, whatever the other flag sets hold.
	Visited uint64
	// Held are the clients that are registered but were not given their baseline yet (see
	// [WebsocketService.Baseline]): a change published now is queued for them, and it is written only if it is not
	// older than their baseline. A client that waits for a change it must get waits for this to be zero first.
	Held int64
}

// KeyedWebsocketService is what a websocket service does for the connections that authenticated with an API key.
type KeyedWebsocketService interface {
	// RegisterKeyed is Register for a connection that authenticated with an API key: the service keeps an identifier of
	// the key (never the key), so that [WebsocketService.DisconnectRevoked] can close the connection when the key does
	// not route to the flag set anymore. The connection is held: the changes of its flag set are queued for it, and
	// none is written before [OrderedWebsocketService.Baseline]. The caller checks the key again after the
	// registration and ends the connection when it does not route to the flag set anymore (a key that was revoked
	// by a swap that ran before the registration never receives a change, as nothing was written), and gives the
	// baseline when it does.
	RegisterKeyed(c WebsocketConnector, flagsetName, apiKey string)
	// Activate tells whether a connection of RegisterKeyed is still registered. It returns false when it is not (its
	// key was revoked or it left): the caller ends the connection.
	Activate(c WebsocketConnector) bool
	// DisconnectRevoked takes out of the list, before it returns, the connections whose key is not in routes anymore or
	// routes to another flag set than the one of the connection, and returns what closes them: the caller runs it away
	// from the swap, a close can take time. Connections without a key are not touched.
	DisconnectRevoked(routes KeyRoutes) []func()
}

// OrderedWebsocketService is what a websocket service does to keep a client from getting a message that is older than
// its state.
// It holds both broadcasts: [OrderedWebsocketService.BroadcastFlagChanges] (no order known) and
// [OrderedWebsocketService.BroadcastChange] (with the snapshot of the swap).
type OrderedWebsocketService interface {
	// BroadcastFlagChanges is sending the diff cache struct to the clients of the flagset, with no order known. A
	// message with no order is the oldest: a client that has a baseline, or a message of a swap queued, does not get
	// it; a client with neither does. See [OrderedWebsocketService.BroadcastChange].
	BroadcastFlagChanges(flagsetName string, diff notifier.DiffCache)
	// BroadcastChange is BroadcastFlagChanges for a change of the swap with the given snapshot (the number that only
	// grows, see [ConfigIdentity.Snapshot]). A client never gets a message that is older than the newest it was
	// queued, nor one that is older than its baseline: a late broadcast of an older swap is dropped. The diff of the
	// baseline's own swap is sent: the client may not have it, and a repeat names the same flags with the same values.
	// Zero is the lowest number, not a wildcard: with no order known a message is dropped for a client that has a
	// baseline or a message of any swap.
	BroadcastChange(flagsetName string, snapshot uint64, diff notifier.DiffCache)
	// Baseline tells the service the snapshot of the state that a connection was given, read after it was registered:
	// the messages of older swaps are never written to it (it has their changes already); that of the swap itself is.
	// A connection of RegisterAnonymous or RegisterKeyed is held until this call: messages are queued for it, but none
	// is written before its baseline is known, so none that is older than its state is ever written. The caller reads
	// the snapshot after the registration and calls Baseline at once.
	Baseline(c WebsocketConnector, snapshot uint64)
}

// WebsocketMonitor is what a websocket service tells about its broadcast.
type WebsocketMonitor interface {
	// Stats returns the counters of the broadcast.
	Stats() WebsocketStats
	// WaitIdle waits until no message is queued or being written, or ctx ends: the shutdown lets the last changes
	// reach the clients that take them.
	WaitIdle(ctx context.Context) error
}

// WebsocketConnections is the registration and disconnect surface of a websocket service.
type WebsocketConnections interface {
	// Register is adding the connection to the list of open connection of the flagset.
	Register(c WebsocketConnector, flagsetName string)
	// RegisterAnonymous is Register for a connection that has no API key: the flag set is the public flag set of
	// the relay, and [WebsocketService.DisconnectAnonymous] closes the connection when it is not anymore.
	RegisterAnonymous(c WebsocketConnector, flagsetName string)
	// DisconnectAnonymous removes the connections without a key whose flag set is not keep (an empty keep removes all
	// of them) and returns their closers so callers do not block on close frames. A connection with a key is never
	// touched.
	DisconnectAnonymous(keep string) []func()
	// DisconnectFlagSet removes every open connection of flagSet and returns their closers so clients reconnect and
	// fetch fresh state.
	DisconnectFlagSet(flagSet string) []func()
	// Deregister is removing the connection from the list of open connection.
	Deregister(c WebsocketConnector)
	// Connections is the number of open connections.
	Connections() int
}

// WebsocketService is the service interface that handle the websocket connections
// This service is able to broadcast a notification to all the open websockets.
type WebsocketService interface {
	KeyedWebsocketService
	WebsocketMonitor
	OrderedWebsocketService
	WebsocketConnections

	// Close stops the writers and closes all open connections. It returns when the writers and the closes ended, or
	// when ctx ends first: the error then wraps the cause of ctx and says how many goroutines it did not wait for.
	Close(ctx context.Context) error
	// Linger makes Close wait for a connection that left the service and still has its socket open, until the returned
	// function is called (or the context of Close ends). The caller must call it within a short bound.
	Linger() (done func())
	// WaitForCleanup waits for all connections to be properly closed, or for the end of ctx.
	WaitForCleanup(ctx context.Context) error
}

// wsClient is a connected websocket client: the connection and the messages that wait for it. The queue is a ring
// of fixed size, so a broadcast to the client allocates nothing.
type wsClient struct {
	queue   [WebsocketQueueDepth]*wsEntry
	conn    WebsocketConnector
	flagset string
	// floor is the snapshot of the state the client was given at baseline: a message that is older is never
	// written. newest is the newest snapshot queued for the client: an older message is never queued after it.
	floor, newest uint64
	head          int
	size          int
	// slot is the place of the client in the slice of its flag set in the index: guarded by indexMu.
	slot int
	mu   sync.Mutex
	// scheduled is set while the client is in the run queue or a writer serves it: it is there at most once, so
	// the writes to one connection are serial and in the order of the broadcasts.
	scheduled bool
	// writing is set while a writer is inside the write to the connection.
	writing bool
	// held is set from the registration of a connection of RegisterAnonymous or RegisterKeyed until its Baseline: the
	// messages are queued but no writer takes them, so that none is written before the floor is known.
	held bool
	// dead is set when the client left or was closed: what waits for it is dropped.
	dead bool
	// closeRequested asks a writer to close the connection (the shutdown and the retirement of a slow client do).
	closeRequested bool
}

// wsEntry is a broadcast: the message, prepared once for every client, and the snapshot of the swap it announces
// (zero for a change with no order known, the lowest number). The clients share it, so a queue holds a pointer for
// each message.
type wsEntry struct {
	msg      *websocket.PreparedMessage
	snapshot uint64
}

// WebsocketBroker is the implementation of the interface.
//
// A broadcast encodes the message once and prepares it once (a [websocket.PreparedMessage], whose frame the library
// builds on the first write for a connection setting and shares with every connection of that setting), puts it in the
// queue of every client of the flag set and returns: it never waits for a client. A fixed pool of writers takes the
// clients that have messages, one message at a time, each write under the write timeout. A client whose write fails or
// times out, or that has [WebsocketQueueDepth] messages waiting, is closed and removed: it reconnects, which is the
// recovery of the protocol.
//
// Lock order: mutex (the registry), then indexMu (the clients of each flag set; its write lock is the only one that
// changes the slices and the slots, so a broadcast under its read lock walks a slice that nobody changes), then the
// lock of a client, which a broadcast takes under the read lock of indexMu to queue its message; runMu is taken after
// the client lock is released, never under indexMu. The client lock can be held only for a few field updates (a writer
// releases it before it writes to the connection), so a broadcast under indexMu never waits for the network. Never take
// mutex or indexMu while holding a client lock or runMu.
type WebsocketBroker struct {
	sets      map[string]*flagsetRun
	anonymous map[WebsocketConnector]struct{}
	keyed     map[WebsocketConnector]uint64
	mutex     *sync.RWMutex
	closed    chan struct{}
	ready     *sync.Cond
	log       *slog.Logger
	limiter   *Limiter
	clients   map[WebsocketConnector]*wsClient
	// index holds the clients of each flag set as a slice: a broadcast looks the set up once and walks the slice. A
	// client knows its place in it (wsClient.slot), so a removal is a swap with the last client. The slices and the
	// slots are read under the read lock of indexMu and written only under its write lock.
	index              map[string][]*wsClient
	waiters            []chan struct{}
	writers            ctxwait.Group
	closers            ctxwait.Group
	rotation           fifo[*flagsetRun]
	flagsetCap         int
	pending            atomic.Int64
	started            int
	writes             atomic.Uint64
	idle               int
	writeTimeout       time.Duration
	queueFull          atomic.Uint64
	stale              atomic.Uint64
	eligible           int
	deferred           atomic.Uint64
	writeErrors        atomic.Uint64
	maxWriters         int
	timeouts           atomic.Uint64
	visited            atomic.Uint64
	held               atomic.Int64
	hasher             keyHasher
	closeOnce          sync.Once
	closedOnce         sync.Once
	idleMu             sync.Mutex
	indexMu            sync.RWMutex
	runMu              sync.Mutex
	stopped            bool
	stopping           bool
	includeFlagDetails bool
}

// NewWebsocketBroker is a constructor to create a new WebsocketBroker.
func NewWebsocketBroker(opts ...Option) *WebsocketBroker {
	streamOpts := newOptions(opts...)

	svc := &WebsocketBroker{
		clients:            map[WebsocketConnector]*wsClient{},
		sets:               map[string]*flagsetRun{},
		index:              map[string][]*wsClient{},
		anonymous:          map[WebsocketConnector]struct{}{},
		keyed:              map[WebsocketConnector]uint64{},
		hasher:             newKeyHasher(),
		mutex:              &sync.RWMutex{},
		closed:             make(chan struct{}),
		log:                streamOpts.log,
		maxWriters:         streamOpts.websocketWriters,
		includeFlagDetails: streamOpts.includeFlagDetails,
		writeTimeout:       streamOpts.writeTimeout,
		limiter:            streamOpts.limiter,
	}
	svc.flagsetCap = max(1, svc.maxWriters/flagsetCapShare)
	svc.ready = sync.NewCond(&svc.runMu)

	return svc
}

// BroadcastFlagChanges sends the diff to the open connections of the flag set and returns at once: the message is
// encoded once, prepared once and queued, and the writers send it. It has no order known, so it is the oldest message
// there is: a client that has a baseline, or a message of a swap in its queue, does not get it (see
// [WebsocketBroker.BroadcastChange]); a client with neither does. A client that has
// [WebsocketQueueDepth] messages waiting is removed at once and closed by a writer; the others still get the change.
// It never does network I/O.
//
// Call it from one goroutine for the service (the relay's single websocket lane does): the messages of one client
// always keep the order of the calls that returned before, but concurrent callers get no order between clients: two
// clients may see two concurrent broadcasts in different orders.
func (w *WebsocketBroker) BroadcastFlagChanges(flagsetName string, diff notifier.DiffCache) {
	w.BroadcastChange(flagsetName, 0, diff)
}

// BroadcastChange is [WebsocketBroker.BroadcastFlagChanges] for the change of a swap: a client that was queued a
// message of a newer swap, or was given the state of a newer one (see [WebsocketBroker.Baseline]), does not get
// this one. The diff of the swap of the baseline is sent: the client may not have it.
func (w *WebsocketBroker) BroadcastChange(flagsetName string, snapshot uint64, diff notifier.DiffCache) {
	if !w.hasClients(flagsetName) {
		return
	}

	msg, err := prepare(flagChangePayload(diff, w.includeFlagDetails))
	if err != nil {
		w.log.LogAttrs(context.Background(), slog.LevelError, "encoding a flag change for the websocket clients",
			slogkit.Err(err))

		return
	}

	entry := &wsEntry{msg: msg, snapshot: snapshot}

	var slow []*wsClient

	// only the clients of this flag set are visited; indexMu is the last lock taken, and nothing is written to a
	// connection under it (enqueue only queues)
	w.indexMu.RLock()

	var visited uint64

	for _, client := range w.index[flagsetName] {
		visited++

		if !w.enqueue(client, entry) {
			slow = append(slow, client)
		}
	}

	w.indexMu.RUnlock()

	w.visited.Add(visited)

	for _, client := range slow {
		w.log.LogAttrs(context.Background(), slog.LevelDebug, "closing a websocket client that does not keep up")
		w.dropClientAsync(client, &w.queueFull)
	}
}

// prepare encodes the payload as [websocket.Conn.WriteJSON] does (the JSON encoder of the standard library, which ends
// the value with a newline) and prepares it once for all the clients: the library frames it once per setting.
func prepare(payload any) (*websocket.PreparedMessage, error) {
	data, err := jsonkit.MarshalWireLine(payload)
	if err != nil {
		return nil, fmt.Errorf("encoding the websocket message: %w", err)
	}

	msg, err := websocket.NewPreparedMessage(websocket.TextMessage, data)
	if err != nil {
		return nil, fmt.Errorf("framing the websocket message: %w", err)
	}

	return msg, nil
}

func isTimeout(err error) bool {
	netErr, ok := errors.AsType[net.Error](err)

	return ok && netErr.Timeout()
}

// WaitIdle waits until no message is queued or being written, or ctx ends. Streams.Close uses it to let the last
// changes reach the clients before the connections close.
func (w *WebsocketBroker) WaitIdle(ctx context.Context) error {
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
		w.idleMu.Lock()
		w.waiters = slices.DeleteFunc(w.waiters, func(other chan struct{}) bool { return other == waiter })
		w.idleMu.Unlock()

		return fmt.Errorf("waiting for the websocket writers: %w", ctx.Err())
	}
}

// Stats returns the counters of the broadcast.
func (w *WebsocketBroker) Stats() WebsocketStats {
	flagSets, slots := w.indexSize()

	return WebsocketStats{
		Writes:        w.writes.Load(),
		WriteTimeouts: w.timeouts.Load(),
		WriteErrors:   w.writeErrors.Load(),
		CapDeferred:   w.deferred.Load(),
		Stale:         w.stale.Load(),
		QueueFull:     w.queueFull.Load(),
		Pending:       w.pending.Load(),
		Writers:       w.liveWriters(),
		FlagSets:      flagSets,
		IndexSlots:    slots,
		Visited:       w.visited.Load(),
		Held:          w.held.Load(),
	}
}

// Baseline fixes the snapshot of the state a connection was given: the messages of older swaps are dropped, those that
// wait for the connection too. It also releases a connection of RegisterAnonymous or RegisterKeyed: until then no
// message was written to it, so none that is older than what the connection is given reaches it.
func (w *WebsocketBroker) Baseline(conn WebsocketConnector, snapshot uint64) {
	w.mutex.RLock()
	client := w.clients[conn]
	w.mutex.RUnlock()

	if client == nil {
		return
	}

	client.mu.Lock()
	client.floor = max(client.floor, snapshot)
	dropped := client.dropOlderLocked()

	release := client.held && !client.dead
	if client.held {
		w.held.Add(-1)
	}

	client.held = false

	// what was queued while the client was held, and is not older than the floor, is written now
	schedule := release && client.size > 0 && !client.scheduled
	if schedule {
		client.scheduled = true
	}

	client.mu.Unlock()

	// what is older than the baseline leaves the ring at once: it would count toward the slots of the queue until a
	// writer served it
	if dropped > 0 {
		w.countStale(uint64(dropped))
		w.done(int64(dropped))
	}

	w.scheduleOrClose(client, schedule)
}

// dropOlderLocked takes the messages that are older than the floor out of the ring, keeping the order of the others,
// and returns how many it took. The caller holds client.mu. The floor only rises in [WebsocketBroker.Baseline], which
// calls this in the same hold of the lock, so a message in the ring is never older than the floor: the writer needs no
// check of its own.
func (c *wsClient) dropOlderLocked() int {
	kept := 0

	for i := range c.size {
		entry := c.queue[(c.head+i)%WebsocketQueueDepth]
		if entry.snapshot < c.floor {
			continue
		}

		c.queue[(c.head+kept)%WebsocketQueueDepth] = entry
		kept++
	}

	dropped := c.size - kept
	for i := kept; i < c.size; i++ {
		c.queue[(c.head+i)%WebsocketQueueDepth] = nil
	}

	c.size = kept

	return dropped
}

// Register is adding the connection to the list of open connection of the flagset.
func (w *WebsocketBroker) Register(conn WebsocketConnector, flagsetName string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.refuseLocked(conn) {
		return
	}

	w.addLocked(&wsClient{conn: conn, flagset: flagsetName})
}

// RegisterAnonymous is Register for a connection that has no API key.
func (w *WebsocketBroker) RegisterAnonymous(conn WebsocketConnector, flagsetName string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.refuseLocked(conn) {
		return
	}

	w.addLocked(&wsClient{conn: conn, flagset: flagsetName, held: true})
	w.anonymous[conn] = struct{}{}
}

// RegisterKeyed is Register for a connection that has an API key.
func (w *WebsocketBroker) RegisterKeyed(conn WebsocketConnector, flagsetName, apiKey string) {
	id := w.hasher.id(apiKey)

	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.refuseLocked(conn) {
		return
	}

	// the client is in the list at once and held: a change that is broadcast before the key is checked again, or
	// before the baseline is read, waits for the connection, so none falls between the registration and the baseline
	w.addLocked(&wsClient{conn: conn, flagset: flagsetName, held: true})
	w.keyed[conn] = id
}

// Activate tells whether a connection of RegisterKeyed is still registered: it is not when its key was revoked or it
// left meanwhile. The connection was in the list since RegisterKeyed (held, see [WebsocketBroker.Baseline]), so
// no change fell between the registration and now.
func (w *WebsocketBroker) Activate(conn WebsocketConnector) bool {
	w.mutex.RLock()
	defer w.mutex.RUnlock()

	_, registered := w.clients[conn]

	return registered
}

// DisconnectRevoked takes the connections of the keys that do not route to their flag set anymore out of the list, and
// returns the closes. Nothing is written to a socket under the lock, and a service with no keyed connection does not
// read the routes.
func (w *WebsocketBroker) DisconnectRevoked(routes KeyRoutes) []func() {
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
		// every keyed connection is in the list: the two are added and removed together
		client := w.clients[conn]

		if set, ok := live[id]; ok && set == client.flagset {
			continue
		}

		retired = append(retired, client)

		w.removeLocked(client)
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
	//nolint:errcheck // best-effort close during teardown or error rollback
	_ = conn.Close()
}

// DisconnectAnonymous removes the connections without a key whose flag set is not keep and returns their closers.
// They are out of the list before it returns, so no change reaches them anymore.
func (w *WebsocketBroker) DisconnectAnonymous(keep string) []func() {
	w.mutex.Lock()

	var (
		closers []func()
		revoked []*wsClient
	)

	for conn := range w.anonymous {
		client := w.clients[conn]
		if client.flagset != keep || keep == "" {
			revoked = append(revoked, client)
			closers = append(closers, func() {
				//nolint:errcheck // best-effort close of revoked WebSocket connection
				_ = client.conn.Close()
			})

			w.removeLocked(client)
			delete(w.anonymous, conn)
		}
	}

	w.mutex.Unlock()

	for _, client := range revoked {
		w.retire(client)
	}

	return closers
}

// DisconnectFlagSet removes every connection of flagSet and returns their closers so clients reconnect and fetch fresh
// state.
func (w *WebsocketBroker) DisconnectFlagSet(flagSet string) []func() {
	w.mutex.Lock()

	var (
		closers []func()
		retired []*wsClient
	)

	for conn, client := range w.clients {
		if client.flagset != flagSet {
			continue
		}

		retired = append(retired, client)

		w.removeLocked(client)
		delete(w.anonymous, conn)
		delete(w.keyed, conn)

		closers = append(closers, func() { closeConn(conn) })
	}

	w.mutex.Unlock()

	for _, client := range retired {
		w.retire(client)
	}

	return closers
}

// Deregister is removing the connection from the list of open connection.
func (w *WebsocketBroker) Deregister(conn WebsocketConnector) {
	w.mutex.Lock()

	client := w.clients[conn]
	if client != nil {
		w.removeLocked(client)
	}

	delete(w.anonymous, conn)
	delete(w.keyed, conn)

	w.mutex.Unlock()

	if client != nil {
		w.retire(client)
	}
}

// Connections is the number of open connections.
func (w *WebsocketBroker) Connections() int {
	w.mutex.RLock()
	defer w.mutex.RUnlock()

	return len(w.clients)
}

// Close removes all open connections, stops the writers and closes the connections: a connection that a writer is
// writing to is closed at once (it ends the write), the others by the writers, so that the close of many connections
// is not serial. The messages that wait are dropped. It returns when the writers ended.
func (w *WebsocketBroker) Close(ctx context.Context) error {
	w.closeOnce.Do(w.shutdown)

	err := w.writers.Wait(ctx)
	if err == nil {
		err = w.closers.Wait(ctx)
	}

	if err != nil {
		return fmt.Errorf("closing the websocket service: %w", err)
	}

	w.closedOnce.Do(func() { close(w.closed) })

	return nil
}

// Linger implements [WebsocketService]. It is called while a close of the service is running it or before it, so that
// [WebsocketBroker.Close] sees it.
func (w *WebsocketBroker) Linger() func() {
	left := make(chan struct{})

	w.closers.Go(func() { <-left })

	return sync.OnceFunc(func() { close(left) })
}

// WaitForCleanup waits for all connections to be properly closed.
func (w *WebsocketBroker) WaitForCleanup(ctx context.Context) error {
	select {
	case <-w.closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for the cleanup of the websocket connections: %w", ctx.Err())
	}
}

// indexSize is the number of flag sets that have a client, and the room that their slices have for clients.
func (w *WebsocketBroker) indexSize() (int, int) {
	slots := 0

	w.indexMu.RLock()
	defer w.indexMu.RUnlock()

	for _, set := range w.index {
		slots += cap(set)
	}

	return len(w.index), slots
}

// hasClients tells whether a flag set has a client: the index holds no empty set.
func (w *WebsocketBroker) hasClients(flagsetName string) bool {
	w.indexMu.RLock()
	defer w.indexMu.RUnlock()

	return len(w.index[flagsetName]) > 0
}

// addLocked registers the client, in the registry and in the index of its flag set, in one step under mutex: a
// broadcast that starts after the registration returned finds it. A client that the connection had before is
// replaced: the new client joins its bucket and the old one leaves its own in one critical section of indexMu, new
// first, so a broadcast never finds the connection missing, not even when the old client was the last of its flag set.
// A held client is counted in the stats here, and the one it replaces is let go of the count. The caller holds mutex.
func (w *WebsocketBroker) addLocked(client *wsClient) {
	previous := w.clients[client.conn]
	w.clients[client.conn] = client

	// the count of held clients has one owner: it rises here for a held client and falls for the one it replaces
	if client.held {
		w.held.Add(1)
	}

	w.indexMu.Lock()
	defer w.indexMu.Unlock()

	// the writers of the index hold the write lock: no broadcast walks the slice while it grows
	set := w.index[client.flagset]
	client.slot = len(set)
	w.index[client.flagset] = append(set, client)

	if previous != nil {
		w.dropIndexedLocked(previous)
		w.releaseHeld(previous)
	}
}

// releaseHeld gives back the held count of a client that the registry replaced, so the count never outlives it.
func (w *WebsocketBroker) releaseHeld(client *wsClient) {
	client.mu.Lock()
	defer client.mu.Unlock()

	if client.held {
		client.held = false
		w.held.Add(-1)
	}
}

// removeLocked takes the client out of the registry and the index. The caller holds mutex.
func (w *WebsocketBroker) removeLocked(client *wsClient) {
	delete(w.clients, client.conn)
	w.unindexLocked(client)
}

// unindexLocked takes the client out of the index of its flag set, and the set out of the index with its last
// client, so the index never outgrows the flag sets that have clients. The caller holds mutex.
func (w *WebsocketBroker) unindexLocked(client *wsClient) {
	w.indexMu.Lock()
	defer w.indexMu.Unlock()

	w.dropIndexedLocked(client)
}

// dropIndexedLocked is unindexLocked for a caller that holds indexMu.
func (w *WebsocketBroker) dropIndexedLocked(client *wsClient) {
	set := w.index[client.flagset]

	slot := client.slot

	// the last client takes the place of the one that leaves; the freed place is cleared so it holds no client
	last := len(set) - 1
	set[slot] = set[last]
	set[slot].slot = slot
	set[last] = nil

	if last == 0 {
		delete(w.index, client.flagset)

		return
	}

	set = set[:last]

	// a flag set that lost most of its clients does not keep the room of its peak: the slice is copied to one of
	// its own length when it is more than four times as long as the clients it holds (the slots do not change)
	if cap(set) > shrinkFactor*max(len(set), shrinkFloor) {
		set = slices.Clone(set)
	}

	w.index[client.flagset] = set
}

// enqueue puts msg in the queue of the client and schedules a writer. It reports false when the queue is full. It
// never blocks on the connection. The message is counted as pending before a writer can see it.
func (w *WebsocketBroker) enqueue(client *wsClient, entry *wsEntry) bool {
	snapshot := entry.snapshot

	client.mu.Lock()

	if client.dead {
		client.mu.Unlock()

		return true
	}

	// a message of a swap that is older than what the client has is never queued; a late broadcast of an older swap
	// must not reach it after a newer one
	if snapshot < client.floor || snapshot < client.newest {
		client.mu.Unlock()
		w.countStale(1)

		return true
	}

	client.newest = snapshot

	if client.size == WebsocketQueueDepth {
		client.mu.Unlock()

		return false
	}

	client.queue[(client.head+client.size)%WebsocketQueueDepth] = entry
	client.size++

	w.pending.Add(1)

	schedule := !client.scheduled && !client.held
	if schedule {
		client.scheduled = true
	}

	client.mu.Unlock()

	w.scheduleOrClose(client, schedule)

	return true
}

// scheduleOrClose schedules the client when the caller set its scheduled flag. When the service stopped between the
// check and the schedule nobody serves the client, so it is closed here.
func (w *WebsocketBroker) scheduleOrClose(client *wsClient, schedule bool) {
	if schedule && !w.schedule(client) {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = client.conn.Close()
	}
}

// schedule puts the client in the run queue of its flag set and wakes a writer, or starts one while the pool is not
// full. It reports false when the service stopped: the client is not queued.
func (w *WebsocketBroker) schedule(client *wsClient) bool {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	if w.stopped {
		return false
	}

	w.enqueueRunLocked(client)

	return true
}

// enqueueRunLocked queues the client behind the others of its flag set. A flag set that holds its cap of writers
// does not enter the rotation: it does when one of its writers is released. The caller holds runMu.
func (w *WebsocketBroker) enqueueRunLocked(client *wsClient) {
	set := w.sets[client.flagset]
	if set == nil {
		set = &flagsetRun{}
		w.sets[client.flagset] = set
	}

	set.queue.push(client)

	if set.inflight >= w.flagsetCap {
		w.deferred.Add(1)

		return
	}

	w.eligible++

	if !set.listed {
		set.listed = true
		w.rotation.push(set)
	}

	w.wakeLocked(w.eligible)
}

// wakeLocked makes sure that a writer will take the clients that wait: it wakes an idle writer when there is one for
// every waiting client, and starts a new one while the pool has room, so that a stalled writer never leaves clients
// waiting behind it while a slot is free. runnable is the number of clients that wait and that no running writer
// takes next. The caller holds runMu.
func (w *WebsocketBroker) wakeLocked(runnable int) {
	switch {
	case runnable > w.idle && w.started < w.maxWriters:
		w.started++

		w.writers.Go(w.writer)
	case w.idle > 0:
		// the waker takes the writer out of the idle count, so the next client sees the ones that are still idle
		w.idle--

		w.ready.Signal()
	}
}

// next returns the next client to serve, waiting for one; nil when the service stopped and nothing is left to do. The
// flag sets take the writers in turn, a client of each at a time, so a flag set with many clients does not make the
// others wait for all of them; a flag set that reaches its cap leaves the rotation until a writer of it ends.
func (w *WebsocketBroker) next() *wsClient {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	for w.rotation.len() == 0 {
		if w.stopped {
			return nil
		}

		w.idle++
		w.ready.Wait()
	}

	set := *w.rotation.front()
	w.rotation.drop()

	set.listed = false

	client := *set.queue.front()
	set.queue.drop()
	set.inflight++
	w.eligible--

	if left := set.queue.len(); left > 0 {
		if set.inflight < w.flagsetCap {
			set.listed = true
			w.rotation.push(set)
		} else {
			w.eligible -= left
			w.deferred.Add(uint64(left))
		}
	}

	return client
}

// release ends the service of a client by a writer: the flag set may use the writer again. The writer takes the next
// client itself, so it counts as one of the clients that wait.
func (w *WebsocketBroker) release(flagsetName string) {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	set := w.sets[flagsetName]
	set.inflight--

	switch {
	case set.queue.len() == 0:
		if set.inflight == 0 {
			delete(w.sets, flagsetName)
		}
	case !set.listed && set.inflight < w.flagsetCap:
		set.listed = true
		w.rotation.push(set)
		w.eligible += set.queue.len()

		if w.eligible > 1 {
			w.wakeLocked(w.eligible - 1)
		}
	}
}

// writer is one goroutine of the pool.
func (w *WebsocketBroker) writer() {
	defer w.writerEnded()

	for {
		client := w.next()
		if client == nil {
			return
		}

		requeue := w.serve(client)

		w.release(client.flagset)

		if requeue && !w.schedule(client) {
			// the service stopped after the write: nobody serves the client again, so it is closed here
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = client.conn.Close()
		}
	}
}

func (w *WebsocketBroker) writerEnded() {
	w.runMu.Lock()
	w.started--
	w.runMu.Unlock()
}

// serve writes one message of the client, and reports whether more wait: the writer puts the client back in the run
// queue then, so the clients take turns.
func (w *WebsocketBroker) serve(client *wsClient) bool {
	client.mu.Lock()

	if client.closeRequested {
		client.scheduled = false
		client.dead = true
		client.mu.Unlock()

		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = client.conn.Close()

		return false
	}

	if client.dead || client.size == 0 {
		client.scheduled = false
		client.mu.Unlock()

		return false
	}

	entry := client.queue[client.head]
	client.queue[client.head] = nil
	client.head = (client.head + 1) % WebsocketQueueDepth
	client.size--

	client.writing = true

	client.mu.Unlock()

	err := w.write(client.conn, entry.msg)

	client.mu.Lock()
	client.writing = false
	gone := client.dead
	// a failed write ends the client: it is closed by settle, or by whoever retired it, never left scheduled
	again := err == nil && (client.size > 0 || client.closeRequested) && !gone

	if !again {
		client.scheduled = false
	}

	client.mu.Unlock()

	// the slow client is out before the message counts as done: whoever waits for the idle service sees the close
	failed := w.settle(client, err, gone)

	w.done(1)

	return again && !failed
}

// write sends one prepared message. A panic of the connection is the error of this write, which drops this client
// only: the writer goes on with the next one (a writer that died would leave its clients waiting for ever).
func (w *WebsocketBroker) write(conn WebsocketConnector, msg *websocket.PreparedMessage) (err error) {
	defer func() {
		if v := recover(); v != nil {
			panicguard.Report(logctx.With(context.Background(), w.log), "websocket write", v)

			err = fmt.Errorf("websocket write: %w", panicguard.ErrPanic)
		}
	}()

	err = conn.WritePrepared(msg, w.writeTimeout)
	if err != nil {
		return fmt.Errorf("websocket write: %w", err)
	}

	return nil
}

// settle counts the end of a write and closes the client when the write failed; it reports whether the client was
// closed or is gone.
func (w *WebsocketBroker) settle(client *wsClient, err error, gone bool) bool {
	switch {
	case err == nil:
		w.writes.Add(1)

		return false
	case gone:
		// the client left or was closed while the write ran: the failure is the end of it, not a slow client
		return true
	case errors.Is(err, os.ErrDeadlineExceeded) || isTimeout(err):
		w.dropClient(client, &w.timeouts)
	default:
		w.dropClient(client, &w.writeErrors)
	}

	return true
}

// done takes n messages out of the pending count and tells the waiters when none is left. The waiters are released
// only if the service is idle when it holds idleMu: a message queued meanwhile keeps the ones that wait for the new
// busy period.
func (w *WebsocketBroker) done(n int64) {
	if n == 0 || w.pending.Add(-n) != 0 {
		return
	}

	w.idleMu.Lock()
	defer w.idleMu.Unlock()

	if w.pending.Load() != 0 {
		return
	}

	for _, waiter := range w.waiters {
		close(waiter)
	}

	w.waiters = nil
}

// dropClient removes a slow client, closes its connection and counts the close in reason. Only the caller that retires
// the client does these: a second broadcast or a write that fails at the same time finds it gone. It is for a writer,
// whose job is network I/O.
func (w *WebsocketBroker) dropClient(client *wsClient, reason *atomic.Uint64) {
	if !w.remove(client) {
		return
	}

	reason.Add(1)

	//nolint:errcheck // best-effort close during teardown or error rollback
	_ = client.conn.Close()
}

// dropClientAsync is dropClient for the broadcaster: the client leaves the registry and is counted at once, and a
// writer closes the connection, so that the broadcast never waits for the network (a close frame to a client that
// does not read takes its deadline).
func (w *WebsocketBroker) dropClientAsync(client *wsClient, reason *atomic.Uint64) {
	if !w.remove(client) {
		return
	}

	reason.Add(1)

	client.mu.Lock()

	switch {
	case client.closeRequested:
		// the shutdown already asked for the close
		client.mu.Unlock()

		return
	case client.writing:
		// the close ends the write; it runs apart, one goroutine for this client, and the connection does not take the
		// turn of the write that is running, so it does not wait for it
		client.closeRequested = true
		client.mu.Unlock()

		//nolint:errcheck // best-effort close during teardown or error rollback
		w.closers.Go(func() { _ = client.conn.Close() })

		return
	}

	client.closeRequested = true
	queue := !client.scheduled
	client.scheduled = true

	client.mu.Unlock()

	// a client that is scheduled is in the run queue or in the hands of a writer that is about to read closeRequested:
	// the one that is not has a close job pushed for it
	if queue && !w.pushClose(client) {
		//nolint:errcheck // best-effort close during teardown or error rollback
		w.closers.Go(func() { _ = client.conn.Close() })
	}
}

// remove takes the client out of the registry and retires it; it reports whether this call retired it.
func (w *WebsocketBroker) remove(client *wsClient) bool {
	w.mutex.Lock()

	if w.clients[client.conn] == client {
		w.removeLocked(client)
		delete(w.anonymous, client.conn)
		delete(w.keyed, client.conn)
	}

	w.mutex.Unlock()

	return w.retire(client)
}

// retire marks a client that left: the messages that wait for it are dropped. It reports whether this call did it, the
// first one wins.
func (w *WebsocketBroker) retire(client *wsClient) bool {
	client.mu.Lock()

	if client.dead {
		client.mu.Unlock()

		return false
	}

	if client.held {
		client.held = false
		w.held.Add(-1)
	}

	dropped := client.size
	client.dead = true
	client.size = 0
	clear(client.queue[:])
	client.mu.Unlock()

	w.done(int64(dropped))

	return true
}

func (w *WebsocketBroker) liveWriters() int {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	return w.started
}

func (w *WebsocketBroker) shutdown() {
	w.mutex.Lock()

	w.stopping = true

	clients := make([]*wsClient, 0, len(w.clients))
	for _, client := range w.clients {
		clients = append(clients, client)
	}

	clear(w.clients)
	w.indexMu.Lock()
	clear(w.index)
	w.indexMu.Unlock()
	clear(w.anonymous)
	clear(w.keyed)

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
		//nolint:errcheck // best-effort close during teardown or error rollback
		w.closers.Go(func() { _ = client.conn.Close() })
	}

	w.runMu.Lock()
	w.stopped = true
	w.ready.Broadcast()
	w.runMu.Unlock()
}

// pushClose puts a client whose connection must be closed in the run queue, and starts a writer for it when the pool
// has room. It reports false when the writers ended: the caller closes the connection.
func (w *WebsocketBroker) pushClose(client *wsClient) bool {
	w.runMu.Lock()
	defer w.runMu.Unlock()

	if w.stopped {
		return false
	}

	w.enqueueRunLocked(client)

	return true
}

// refuseLocked closes a connection that registers after the service closed: nobody would write to it or close it
// later. The caller holds the mutex, so the close runs apart (a connection that races with the shutdown, not a
// broadcast).
func (w *WebsocketBroker) refuseLocked(conn WebsocketConnector) bool {
	if !w.stopping {
		return false
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	w.closers.Go(func() { _ = conn.Close() })

	return true
}

// countStale counts messages that a client did not get because it had a newer state.
func (w *WebsocketBroker) countStale(count uint64) {
	w.stale.Add(count)
	w.limiter.addStale(TransportWebsocket, count)
}
