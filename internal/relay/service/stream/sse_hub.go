package stream

import (
	"sync"

	"github.com/blackbirdworks/semaphore/pkgs/datestamp"
)

// eventOrder is the place of a configuration among the ones of a flag set (see [ConfigIdentity]).
type eventOrder struct {
	etag     string
	stamp    string
	snapshot uint64
}

// sseEvent is one change announced to the clients of a flag set: the frame as it is written, built once for all.
type sseEvent struct {
	// id is the id of the event, the ETag of the configuration.
	id string
	// wire is the frame as it is written on the stream.
	wire string
	// order orders the events of a flag set.
	order eventOrder
}

// sseObserver is the place of one client of a stream. It holds at most one event that waits for the client: the newest
// one, so that a client that does not read costs a slot and not a queue, and the publisher never waits for it.
type sseObserver struct {
	wake      chan struct{}
	quit      chan struct{}
	pending   *sseEvent
	told      string
	floor     eventOrder
	newest    eventOrder
	mu        sync.Mutex
	heartbeat bool
}

// sseHub is the set of the clients of the streams, by stream id. A publication reaches every client of the stream
// without waiting for any of them; the hub never replays an event to a client that subscribes later.
type sseHub struct {
	streams map[streamKey]map[*sseObserver]struct{}
	mu      sync.RWMutex
	closed  bool
}

// olderThan reports whether the configuration is older than the other one: it has a lower snapshot, or an earlier
// scheduled date with the same snapshot or the same ETag (a scheduled change carries the latest snapshot of the relay,
// which may be higher than the one of the swap that made the flag set).
func (o eventOrder) olderThan(other eventOrder) bool {
	if o.snapshot < other.snapshot {
		return true
	}

	sameContent := o.etag != "" && o.etag == other.etag

	return (o.snapshot == other.snapshot || sameContent) && datestamp.After(other.stamp, o.stamp)
}

// redundant reports whether the live event with the id is the one that the client has already, and forgets it: the
// first event of another id ends the suppression, the client has to hear it.
func (o *sseObserver) redundant(id string) bool {
	if o.told == "" {
		return false
	}

	same := id == o.told
	o.told = ""

	return same
}

// offer puts an event in the place of the client and reports what became of it: kept, older than what the client
// has or is about to get (dropped), or kept in place of an older one that had not been sent yet (superseded).
func (o *sseObserver) offer(event *sseEvent) (bool, bool) {
	o.mu.Lock()

	if event.order.olderThan(o.floor) || event.order.olderThan(o.newest) {
		o.mu.Unlock()

		return true, false
	}

	o.newest = event.order

	superseded := o.pending != nil
	o.pending = event
	o.mu.Unlock()

	o.signal()

	return false, superseded
}

// setFloor fixes the state the client connected at; the events that are older are never sent. The event of that very
// state is: the client may not have been told of it, and a repeat only costs one more fetch. It is called once for a
// client.
func (o *sseObserver) setFloor(state eventOrder) {
	o.mu.Lock()
	o.floor = state
	o.mu.Unlock()
}

// beat asks for a comment on the stream of the client.
func (o *sseObserver) beat() {
	o.mu.Lock()
	o.heartbeat = true
	o.mu.Unlock()

	o.signal()
}

// take empties the place of the client: the event to send (nil for none), whether a comment is due, and whether an
// event that waited was dropped because the floor rose after it was offered.
func (o *sseObserver) take() (*sseEvent, bool, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	event, heartbeat := o.pending, o.heartbeat
	o.pending, o.heartbeat = nil, false

	if event != nil && event.order.olderThan(o.floor) {
		return nil, heartbeat, true
	}

	return event, heartbeat, false
}

func (o *sseObserver) signal() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

func newSSEHub() *sseHub {
	return &sseHub{streams: map[streamKey]map[*sseObserver]struct{}{}}
}

// subscribe adds a client to the stream; it reports false when the hub is closed.
func (h *sseHub) subscribe(key streamKey) (*sseObserver, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil, false
	}

	observer := &sseObserver{wake: make(chan struct{}, 1), quit: make(chan struct{})}

	if h.streams[key] == nil {
		h.streams[key] = map[*sseObserver]struct{}{}
	}

	h.streams[key][observer] = struct{}{}

	return observer, true
}

// unsubscribe removes a client; a stream with no client is forgotten.
func (h *sseHub) unsubscribe(key streamKey, observer *sseObserver) {
	h.mu.Lock()
	defer h.mu.Unlock()

	delete(h.streams[key], observer)

	if len(h.streams[key]) == 0 {
		delete(h.streams, key)
	}
}

// hasClients reports whether the stream has a client.
func (h *sseHub) hasClients(key streamKey) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return len(h.streams[key]) > 0
}

// clients is the number of subscribed clients of all the streams.
func (h *sseHub) clients() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	total := 0
	for _, observers := range h.streams {
		total += len(observers)
	}

	return total
}

// publish hands the event to every client of the stream and returns how many events were dropped or superseded.
func (h *sseHub) publish(key streamKey, event *sseEvent) uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	var stale uint64

	for observer := range h.streams[key] {
		dropped, superseded := observer.offer(event)
		if dropped || superseded {
			stale++
		}
	}

	return stale
}

// heartbeat asks for a comment on every stream with a client.
func (h *sseHub) heartbeat() {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for _, observers := range h.streams {
		for observer := range observers {
			observer.beat()
		}
	}
}

// close ends the loops of all the clients; no client subscribes afterwards.
func (h *sseHub) close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return
	}

	h.closed = true

	for _, observers := range h.streams {
		for observer := range observers {
			close(observer.quit)
		}
	}
}
