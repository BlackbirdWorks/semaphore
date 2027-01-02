package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// stampSeparator joins the ETag and the stamp in an event id; an ETag is hexadecimal and a stamp is base 36, so neither
// holds it.
const stampSeparator = "~"

// heartbeatFrame is the comment that keeps a quiet stream open.
const heartbeatFrame = ": heartbeat\n\n"

// SSEService is the service interface that handles SSE connections.
// It dispatches OFREP flag change events (OpenFeature ADR-0008) scoped to specific
// flagset names so that only clients connected with an API key belonging to a given
// flagset receive the corresponding events.
type SSEService interface {
	// BroadcastFlagChanges sends an OFREP refetchEvaluation event to the clients subscribed to the given flagset
	// stream, with no order known: that event is the oldest there is, so a client that already has a floor or an
	// event of a swap queued does not get it, and a client with neither does.
	BroadcastFlagChanges(flagsetName string, diff notifier.DiffCache) error
	// BroadcastConfigChange is BroadcastFlagChanges for a change whose configuration is known: the event carries
	// its identity, which a provider names in the re-fetch.
	BroadcastConfigChange(flagsetName string, config ConfigIdentity) error
	// ServeHTTP handles incoming SSE client connections without a key (their stream is the anonymous one of the flag
	// set). The request must carry a "stream" query parameter set to the target flagset name, which is only a name:
	// whatever it holds, it is never read as the marker of the anonymous stream.
	ServeHTTP(w http.ResponseWriter, r *http.Request)
	// ServeKeyed is ServeHTTP for a client that authenticated with an API key (or an empty key for an anonymous stream):
	// for a keyed client the service keeps an identifier of the key (never the key), so that
	// [SSEService.DisconnectRevoked] can end the stream when the key does not route to the flag set anymore. The stream
	// is still shared by every client of the flag set: a message is published once.
	// stillValid is called once the client is registered: a key revoked or public flag set withdrawn while the request
	// was being set up is then refused (a revalidation that ran before the registration could not see the client).
	ServeKeyed(w http.ResponseWriter, r *http.Request, apiKey string, stillValid func() bool)
	// DisconnectRevoked ends the streams of the clients whose key is not in routes anymore or routes to another flag
	// set than the one of the stream. It cancels their requests and never waits for a client.
	DisconnectRevoked(routes KeyRoutes)
	// DisconnectAnonymous closes the streams of the clients without a key whose flag set is not keep; an empty keep
	// closes all of them. A client with a key is never touched.
	DisconnectAnonymous(keep string)
	// DisconnectFlagSet ends every open stream of flagSet so clients reconnect and fetch fresh state.
	DisconnectFlagSet(flagSet string)
	// Connections is the number of connected clients.
	Connections() int
	// SetOnSubscribe registers a callback invoked when a client subscribes to
	// any stream. The streamID matches the flagset name used in BroadcastFlagChanges.
	SetOnSubscribe(fn func(streamID string))
	// Close shuts down the SSE server and disconnects all clients. It waits for the heartbeats and the subscribe
	// callbacks to end, within ctx: the error wraps the cause of ctx when it ends first.
	Close(ctx context.Context) error
}

// streamKey names a stream: a flag set and whether its clients have no API key. The clients without a key have a
// stream of their own next to the one of the flag set, so that the relay can close them when the anonymous access
// ends. A flag set is never told from the other kind by its name: a flag set named "anonymous:foo" is a flag set.
type streamKey struct {
	flagset   string
	anonymous bool
}

// SSEBroker is the implementation of SSEService.
//
// Every client of a stream has one place for the event that waits for it, and the place holds the newest event only: a
// client that reads slowly is told of the newest change and skips the ones in between (an event only tells the
// client to fetch again, so no change is lost), and an event is never written after a newer one. A publication
// never waits for a client.
type SSEBroker struct {
	log         *slog.Logger
	jitter      func() float64
	anonymous   map[*anonymousClient]struct{}
	keyed       map[*keyedClient]struct{}
	done        chan struct{}
	now         func() time.Time
	base        time.Time // the reading of now when the broker was made: the pace of the warn line counts from it
	hub         *sseHub
	onSubscribe atomic.Pointer[func(streamID string)]
	limiter     *Limiter
	// heartbeats and callbacks are the goroutines of the service, apart from the requests (the server waits for them)
	heartbeats   ctxwait.Group
	callbacks    ctxwait.Group
	writeTimeout time.Duration
	reconnectMax time.Duration
	reconnectMin time.Duration
	hasher       keyHasher
	// resumeLine is the pace of the line about resumed streams whose state could not be read.
	resumeLine      logPace
	closeOnce       sync.Once
	muActiveStreams sync.Mutex
	// heartbeatInterval is the period of the heartbeat; 0 means there is none.
	heartbeatInterval time.Duration
}

// ConfigIdentity names the configuration of a flag set that a change leads to: the ETag the OFREP bulk evaluation
// compares with the one a replica serves, and the date the configuration was built.
type ConfigIdentity struct {
	ModifiedAt time.Time
	ETag       string
	// Stamp names the scheduled steps that have taken effect (see [service.ConfigVersioned.ConfigStamp]): empty for
	// none. It does not change the ETag the event carries, only the id of the event.
	Stamp string
	// Snapshot orders the configurations of a flag set: the number of the swap of the relay that produced it, which only
	// grows. A stream never announces a change that is older than the state its client connected at, nor older than
	// one it announced already. Zero is the lowest number, not a wildcard: an event with no order known (zero) is
	// dropped for a client that has a state or an event of any swap. Configurations of the same snapshot, or of the same
	// ETag, are ordered by the scheduled date of Stamp.
	Snapshot uint64
}

// anonymousClient is a connected client without a key: the way to end its request.
type anonymousClient struct {
	cancel  context.CancelFunc
	flagset string
}

// keyedClient is a connected client with an API key: the identifier of the key, the flag set of its stream, and the
// way to end its request.
type keyedClient struct {
	cancel  context.CancelFunc
	rc      *http.ResponseController
	flagset string
	keyID   uint64
	revoked atomic.Bool
	// mu guards done: the handler sets it before it returns, and a revocation touches the response only while it is
	// not set (the server clears the state of a response when its request ends).
	mu   sync.Mutex
	done bool
}

// streamWriter is the writer of one stream: it sets the write deadline before every write and clears it after, and
// drops what is written to a client whose key was revoked. A deadline left armed would reset a quiet stream (HTTP/2)
// between two heartbeats.
type streamWriter struct {
	http.ResponseWriter

	rc      *http.ResponseController
	revoked *atomic.Bool
	now     func() time.Time
	timeout time.Duration
}

// frameSink is where the frames of a stream are written: the response of the client.
type frameSink interface {
	http.ResponseWriter
	// writeFrame writes the frames and reports whether the client took them.
	writeFrame(frame string) bool
	// flushFrame sends what was written to the client and reports whether the client took it.
	flushFrame() bool
}

// NewSSEBroker creates a new SSEService.
func NewSSEBroker(opts ...Option) *SSEBroker {
	cfg := newOptions(opts...)

	svc := &SSEBroker{
		hub:          newSSEHub(),
		jitter:       cfg.jitter,
		reconnectMin: cfg.reconnectMin,
		reconnectMax: cfg.reconnectMax,
		anonymous:    map[*anonymousClient]struct{}{},
		keyed:        map[*keyedClient]struct{}{},
		hasher:       newKeyHasher(),
		writeTimeout: cfg.writeTimeout,
		now:          cfg.now,
		base:         cfg.now(),
		done:         make(chan struct{}),
		log:          cfg.log,
		limiter:      cfg.limiter,
	}
	if interval := cfg.sseHeartbeatInterval; interval > 0 {
		svc.heartbeatInterval = interval
		svc.heartbeats.Go(svc.sendHeartbeats)
	}

	return svc
}

// BroadcastFlagChanges only notifies that the flags changed, the diff is not sent:
// providers re-fetch their evaluations when they receive the event. The event has no order known and is the oldest:
// see [SSEService].
func (s *SSEBroker) BroadcastFlagChanges(flagsetName string, _ notifier.DiffCache) error {
	return s.BroadcastConfigChange(flagsetName, ConfigIdentity{ModifiedAt: clock.Now()})
}

// ID is the id of the event that announces the configuration, and the id a client resumes with: the ETag, followed by
// "~" and the stamp when a scheduled step has taken effect. A step changes what the flag set serves with no change of
// its ETag, so the stamp makes the event of the step another event than the one of the configuration, and a client that
// holds the id of the configuration is told of the step. Empty when the configuration has no ETag.
func (c ConfigIdentity) ID() string {
	if c.ETag == "" || c.Stamp == "" {
		return c.ETag
	}

	return c.ETag + stampSeparator + c.Stamp
}

// order is the place of the configuration among the ones of its flag set.
func (c ConfigIdentity) order() eventOrder {
	return eventOrder{etag: c.ETag, stamp: c.Stamp, snapshot: c.Snapshot}
}

// BroadcastConfigChange sends the refetchEvaluation event with the identity of the configuration. The event id is
// [ConfigIdentity.ID] (see [eventFrame]), so a client can resume with it on any replica.
func (s *SSEBroker) BroadcastConfigChange(flagsetName string, config ConfigIdentity) error {
	keyed, anonymous := streamKey{flagset: flagsetName}, streamKey{flagset: flagsetName, anonymous: true}

	// no client: the event is not built
	if !s.hub.hasClients(keyed) && !s.hub.hasClients(anonymous) {
		return nil
	}

	built, err := eventFrame(config)
	if err != nil {
		return fmt.Errorf("sse: failed to marshal OFREP event for stream %q: %w", flagsetName, err)
	}

	event := &sseEvent{id: built.id, wire: built.wire(), order: config.order()}

	s.limiter.addStale(TransportSSE, s.hub.publish(keyed, event))
	s.limiter.addStale(TransportSSE, s.hub.publish(anonymous, event))

	return nil
}

// Connections is the number of connected clients: those that the hub holds, which an event published now reaches.
func (s *SSEBroker) Connections() int { return s.hub.clients() }

// DisconnectAnonymous ends the requests of the clients without a key whose flag set is not keep. It cancels their
// request contexts, so the library ends each subscription itself: removing the stream under them would leave one
// goroutine of the library blocked per client.
func (s *SSEBroker) DisconnectAnonymous(keep string) {
	s.muActiveStreams.Lock()

	var revoked []context.CancelFunc

	for client := range s.anonymous {
		if client.flagset != keep || keep == "" {
			revoked = append(revoked, client.cancel)
		}
	}

	s.muActiveStreams.Unlock()

	for _, cancel := range revoked {
		cancel()
	}
}

// revokedDeadline is the write deadline of a revoked stream: in the past, so a blocked write ends at once.
func revokedDeadline() time.Time { return time.Unix(1, 0) }

func (w *streamWriter) Write(data []byte) (int, error) {
	if !w.arm() {
		return 0, io.ErrClosedPipe
	}

	defer w.disarm()

	n, err := w.ResponseWriter.Write(data)
	if err != nil {
		return n, fmt.Errorf("write event: %w", err)
	}

	return n, nil
}

func (w *streamWriter) flushFrame() bool {
	if !w.arm() {
		return false
	}

	defer w.disarm()

	err := w.rc.Flush()

	return err == nil || errors.Is(err, http.ErrNotSupported)
}

// arm sets the deadline of the next write; it reports false when the client was revoked.
func (w *streamWriter) arm() bool {
	if w.revoked != nil && w.revoked.Load() {
		return false
	}

	// real time on purpose: a network deadline is enforced by the runtime poller, not by clock.Now. A writer that does
	// not support deadlines (a test recorder) is written to as before.
	//nolint:errcheck // best-effort socket deadline update
	_ = w.rc.SetWriteDeadline(w.now().Add(w.timeout))

	if w.revoked != nil && w.revoked.Load() {
		// revoked while the deadline was set: the deadline of the revocation must be the last one
		//nolint:errcheck // best-effort socket deadline update
		_ = w.rc.SetWriteDeadline(revokedDeadline())

		return false
	}

	return true
}

// teardown sets the deadline of the write that the server makes when the handler returns (the last chunk): always a
// deadline, the one of the revocation when the stream was revoked, so that a client that does not read never holds the
// connection.
func (w *streamWriter) teardown() {
	if w.revoked == nil || !w.revoked.Load() {
		//nolint:errcheck // best-effort socket deadline update
		_ = w.rc.SetWriteDeadline(w.now().Add(w.timeout))
	}

	// checked after the set: a revocation that comes in between must have the last word
	if w.revoked != nil && w.revoked.Load() {
		//nolint:errcheck // best-effort socket deadline update
		_ = w.rc.SetWriteDeadline(revokedDeadline())
	}
}

// disarm clears the deadline after a write, unless the stream was revoked meanwhile.
func (w *streamWriter) disarm() {
	if w.revoked != nil && w.revoked.Load() {
		return
	}

	//nolint:errcheck // best-effort socket deadline update
	_ = w.rc.SetWriteDeadline(time.Time{})

	if w.revoked != nil && w.revoked.Load() {
		//nolint:errcheck // best-effort socket deadline update
		_ = w.rc.SetWriteDeadline(revokedDeadline())
	}
}

// DisconnectRevoked ends the requests of the clients whose key does not route to their flag set anymore. The requests
// are cancelled after the lock is released, and a cancel never waits for the client.
func (s *SSEBroker) DisconnectRevoked(routes KeyRoutes) {
	s.muActiveStreams.Lock()
	keyed := len(s.keyed) > 0
	s.muActiveStreams.Unlock()

	if !keyed {
		return
	}

	live := s.hasher.liveIDs(routes)

	s.muActiveStreams.Lock()

	var revoked []*keyedClient

	for client := range s.keyed {
		if set, ok := live[client.keyID]; !ok || set != client.flagset {
			client.revoked.Store(true)

			revoked = append(revoked, client)

			delete(s.keyed, client)
		}
	}

	s.muActiveStreams.Unlock()

	cancelKeyedStreams(revoked)
}

// DisconnectFlagSet ends every open stream (anonymous or keyed) of flagSet so clients reconnect and fetch fresh state.
func (s *SSEBroker) DisconnectFlagSet(flagSet string) {
	s.muActiveStreams.Lock()

	var (
		anonymous []context.CancelFunc
		revoked   []*keyedClient
	)

	for client := range s.anonymous {
		if client.flagset == flagSet {
			anonymous = append(anonymous, client.cancel)
		}
	}

	for client := range s.keyed {
		if client.flagset == flagSet {
			client.revoked.Store(true)
			revoked = append(revoked, client)
			delete(s.keyed, client)
		}
	}

	s.muActiveStreams.Unlock()

	for _, cancel := range anonymous {
		cancel()
	}

	cancelKeyedStreams(revoked)
}

func cancelKeyedStreams(revoked []*keyedClient) {
	for _, client := range revoked {
		// a write that is blocked on the network ends now, and the request is cancelled; the response of a request that
		// has returned is not touched
		client.mu.Lock()

		if !client.done {
			//nolint:errcheck // best-effort socket deadline update
			_ = client.rc.SetWriteDeadline(revokedDeadline())
		}

		client.mu.Unlock()

		client.cancel()
	}
}

// ServeKeyed serves a client that authenticated with an API key, or an anonymous client when apiKey is empty.
func (s *SSEBroker) ServeKeyed(w http.ResponseWriter, r *http.Request, apiKey string, stillValid func() bool) {
	if apiKey == "" {
		s.serve(w, r, nil, true, stillValid)

		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	client := &keyedClient{
		cancel: cancel, flagset: r.URL.Query().Get("stream"), keyID: s.hasher.id(apiKey),
		rc: http.NewResponseController(w),
	}

	s.muActiveStreams.Lock()
	s.keyed[client] = struct{}{}
	s.muActiveStreams.Unlock()

	defer func() {
		client.mu.Lock()
		client.done = true
		client.mu.Unlock()

		s.muActiveStreams.Lock()
		delete(s.keyed, client)
		s.muActiveStreams.Unlock()

		cancel()
	}()

	if !stillValid() {
		// the key was revoked between the check of the request and the registration: the client is told, the stream
		// does not start
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)

		return
	}

	s.serve(w, r.WithContext(ctx), &client.revoked, false, nil)
}

// ServeHTTP serves a client without a key.
func (s *SSEBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.serve(w, r, nil, true, nil)
}

// SetOnSubscribe sets the callback called when a client subscribes to a stream.
func (s *SSEBroker) SetOnSubscribe(fn func(streamID string)) {
	s.onSubscribe.Store(&fn)
}

// Close closes all the SSE streams.
func (s *SSEBroker) Close(ctx context.Context) error {
	s.closeOnce.Do(func() { close(s.done) })
	s.hub.close()

	err := s.heartbeats.Wait(ctx)
	if err == nil {
		err = s.callbacks.Wait(ctx)
	}

	if err != nil {
		return fmt.Errorf("closing the SSE service: %w", err)
	}

	return nil
}

// resumeStateFailed records that the state of the flag set of a stream could not be read when its client resumed: the
// stream still connects, the client gets no catch-up and learns of the next change as usual. Every failure is counted
// in the limiter; the log has one line a minute at most, with the number of failures since the previous line and
// neither a stream, a key nor the error (which may name the key).
func (s *SSEBroker) resumeStateFailed(ctx context.Context) {
	if s.limiter != nil {
		s.limiter.resumeStateErrors.Add(1)
	}

	count, due := s.resumeLine.note(s.now().Sub(s.base))
	if !due {
		return
	}

	s.log.LogAttrs(ctx, slog.LevelWarn,
		"the state of the flag set could not be read for resumed streams: the clients get no catch-up "+
			"(one line per minute at most)",
		slog.Uint64("failed", count))
}

func (s *SSEBroker) serve(
	w http.ResponseWriter, r *http.Request, revoked *atomic.Bool, anonymous bool, stillValid func() bool,
) {
	key := streamKey{flagset: r.URL.Query().Get("stream"), anonymous: anonymous}

	if anonymous {
		ctx, cancel := context.WithCancel(r.Context())
		client := &anonymousClient{cancel: cancel, flagset: key.flagset}

		s.muActiveStreams.Lock()
		s.anonymous[client] = struct{}{}
		s.muActiveStreams.Unlock()

		defer func() {
			s.muActiveStreams.Lock()
			delete(s.anonymous, client)
			s.muActiveStreams.Unlock()

			cancel()
		}()

		r = r.WithContext(ctx)
	}

	if stillValid != nil && !stillValid() {
		// Public access was withdrawn between authorization and registration.
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)

		return
	}

	writer := &streamWriter{
		ResponseWriter: w,
		rc:             http.NewResponseController(w),
		revoked:        revoked,
		timeout:        s.writeTimeout,
		now:            s.now,
	}
	// the server writes the last chunk of the response when the handler returns, after the last write cleared its
	// deadline: a client that stopped reading would hold the connection. The teardown keeps a deadline (the one of the
	// revocation when there is one).
	defer writer.teardown()

	// the Last-Event-ID is the service's: an id it does not know is never an error
	lastID := r.Header.Get(lastEventIDHeader)

	s.stream(writer, r, key, newResume(r.Context()), lastID)
}

// stream writes the events of the stream to the client until it leaves or the service closes. The client is
// subscribed first, then the state of the flag set is read, then the response starts: a change that lands before the
// read is in the state (the client is told of it by the catch-up when it resumed), one that lands after is newer than
// the state and reaches the client, and the client never reads a response that is older than the state it was told of.
func (s *SSEBroker) stream(w frameSink, r *http.Request, key streamKey, start *resume, lastID string) {
	setSSEHeaders(w.Header())

	if key.flagset == "" {
		http.Error(w, "Please specify a stream!", http.StatusInternalServerError)

		return
	}

	observer, open := s.hub.subscribe(key)
	if !open {
		return
	}

	defer s.hub.unsubscribe(key, observer)

	if callback := s.onSubscribe.Load(); callback != nil {
		// the callback belongs to the owner of the service: its panic is logged and ends this call only
		callbackCtx := logctx.With(context.WithoutCancel(r.Context()), s.log)

		s.callbacks.Go(func() {
			panicguard.Run(callbackCtx, "stream subscribe callback", func() { (*callback)(key.flagset) })
		})
	}

	ctx := r.Context()

	catchUp := s.begin(ctx, observer, start, lastID)

	w.WriteHeader(http.StatusOK)

	// some browsers fire the "open" event of an EventSource only once the first bytes of the body are received
	preamble := ": connected\n\n"

	if retry := reconnectDelay(s.reconnectMin, s.reconnectMax, s.jitter); retry > 0 {
		preamble += "retry: " + strconv.FormatInt(retry.Milliseconds(), 10) + "\n\n"
	}

	if !w.writeFrame(preamble+catchUp) || !flush(w) {
		// the client is gone or was revoked before its first frame: the stream ends here and the failure is counted
		if s.limiter != nil {
			s.limiter.startWriteErrors.Add(1)
		}

		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-observer.quit:
			return
		case <-observer.wake:
		}

		if !s.deliver(w, observer) {
			return
		}
	}
}

// begin reads the state of the flag set for a client that is subscribed: the client gets no event that is older,
// and the event of the catch-up when it resumed and is behind.
func (s *SSEBroker) begin(ctx context.Context, observer *sseObserver, start *resume, lastID string) string {
	if start == nil {
		return ""
	}

	config, behind, err := start.start(lastID)
	if err != nil && lastID != "" {
		s.resumeStateFailed(ctx)
	}

	observer.setFloor(config.order())

	if !behind {
		// a client that holds the state is not told of the live event that repeats it: the id it has is the one served
		if lastID != "" && err == nil {
			observer.told = config.ID()
		}

		return ""
	}

	// the event that tells the client of the state; the client has its id from then on
	catchUp, err := eventFrame(config)
	if err != nil {
		return ""
	}

	observer.told = catchUp.id

	return catchUp.wire()
}

// deliver writes what waits for the client and reports whether the client still takes writes.
func (s *SSEBroker) deliver(w frameSink, observer *sseObserver) bool {
	event, heartbeat, dropped := observer.take()
	if dropped {
		s.limiter.addStale(TransportSSE, 1)
	}

	// the catch-up told the client of the event with this id already
	if event != nil && observer.redundant(event.id) {
		event = nil
	}

	if event == nil && !heartbeat {
		return true
	}

	// an event and a heartbeat are two writes of one flush: no string is built for the pair
	if event != nil && !w.writeFrame(event.wire) {
		return false
	}

	if heartbeat && !w.writeFrame(heartbeatFrame) {
		return false
	}

	return flush(w)
}

// writeFrame writes frames to the client and reports whether the write was taken.
func (w *streamWriter) writeFrame(frame string) bool {
	if !w.arm() {
		return false
	}

	defer w.disarm()

	// the string goes to the response as it is: a conversion to bytes would be one copy of the frame for each client
	_, err := io.WriteString(w.ResponseWriter, frame)

	return err == nil
}

// flush sends what was written to the client and reports whether the client still takes writes.
func flush(w frameSink) bool { return w.flushFrame() }

// sendHeartbeats periodically sends an SSE comment on every stream with connected clients,
// so that proxies and load balancers do not close the connections while no flag changes.
func (s *SSEBroker) sendHeartbeats() {
	// The heartbeat fires every interval (no jitter, no backoff, first one after an interval) and ends when Close
	// closes s.done (the wake of the loop); a panicking heartbeat is logged and the loop goes on.
	ticks, stopTicks := poller.NewTicker(s.heartbeatInterval)
	defer stopTicks()

	ctx := logctx.With(context.Background(), s.log)

	//nolint:errcheck // poller loop runs until context cancellation
	_ = poller.Run(ctx, &poller.Config{Ticks: ticks, Wake: s.done}, func(context.Context) error {
		select {
		case <-s.done:
			return poller.ErrStop
		default:
		}

		s.hub.heartbeat()

		return nil
	})
}

func setSSEHeaders(header http.Header) {
	header.Set("Content-Type", "text/event-stream")

	if existing := header.Get("Cache-Control"); existing == "" {
		header.Set("Cache-Control", "no-cache")
	} else if !strings.Contains(existing, "no-cache") {
		header.Set("Cache-Control", existing+", no-cache")
	}

	header.Set("Connection", "keep-alive")
}
