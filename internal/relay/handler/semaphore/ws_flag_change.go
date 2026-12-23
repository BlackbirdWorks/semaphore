package semaphore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// writeDeadline is the time the network gets to take a ping.
const writeDeadline = 10 * time.Second

// closeFrameDeadline is the time the network gets to take the close frame.
const closeFrameDeadline = 500 * time.Millisecond

// defaultPingInterval is how often a keep-alive ping is sent to the client.
const defaultPingInterval = 1 * time.Second

// maxReadBytes is the largest message a client may send: none is expected (the stream only writes), so the read of a
// control frame (at most 125 bytes, RFC 6455) is all there is to bound. A larger frame closes the connection (1009)
// before it is buffered.
const maxReadBytes = 512

// writeBufferBytes is the write buffer each websocket connection holds while it is open. The connection writes two
// things only: a prepared message (a flag change), which the library sends as one frame without passing it through
// the buffer, and a ping, whose payload is empty (a control frame is at most 125 bytes, RFC 6455). The default of 4096
// bytes would sit idle for every connected client.
const writeBufferBytes = 256

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

var _ stream.WebsocketConnector = (*threadSafeConn)(nil)

// threadSafeConn serializes all writes to a single websocket connection.
// gorilla/websocket only supports one concurrent writer, and both the ping
// loop and the flag-change broadcast write to the same connection. Without
// this guard the relay proxy panics with "concurrent write to websocket
// connection" (see issue #5463). The turn to write is a channel of one, not a
// mutex, so that a writer waits for it no longer than its own timeout.
type threadSafeConn struct {
	conn writeConn
	turn chan struct{}
}

// writeConn is what the writers use of a websocket connection: *websocket.Conn implements it.
type writeConn interface {
	SetWriteDeadline(deadline time.Time) error
	WritePreparedMessage(msg *websocket.PreparedMessage) error
	WriteMessage(messageType int, data []byte) error
	WriteControl(messageType int, data []byte, deadline time.Time) error
	Close() error
}

// WSFlagChange is the implementation of the controller.
type WSFlagChange struct {
	websocketService stream.WebsocketService
	flagsetManager   service.FlagSetResolver
	upgrader         websocket.Upgrader
	// allowedOrigins are the origins besides the one of the relay that may open the stream from a browser.
	allowedOrigins []string
	// pingInterval is the keep-alive ping period; defaults to defaultPingInterval.
	pingInterval time.Duration
}

// WSOption configures a WSFlagChange.
type WSOption func(*WSFlagChange)

func newThreadSafeConn(conn writeConn) *threadSafeConn {
	return &threadSafeConn{conn: conn, turn: make(chan struct{}, 1)}
}

// WritePrepared satisfies stream.WebsocketConnector (used by BroadcastFlagChanges): it sends the message that the
// broadcast prepared once for all the clients, and fails when the client does not take it within timeout.
func (c *threadSafeConn) WritePrepared(msg *websocket.PreparedMessage, timeout time.Duration) error {
	err := c.write(timeout, func(conn writeConn) error { return conn.WritePreparedMessage(msg) })
	if err != nil {
		return fmt.Errorf("write websocket message: %w", err)
	}

	return nil
}

// Close tells the client that the relay ends the connection (a close frame) and closes it: the relay does it when the
// access of the client ends, a write is stuck, or the relay stops. The frame is sent only when no write is in progress:
// a client that does not read would hold the close for the whole deadline, and it would not get the frame anyway.
func (c *threadSafeConn) Close() error {
	select {
	case c.turn <- struct{}{}:
		//nolint:forbidigo,errcheck // runtime poller clock; best-effort close frame
		_ = c.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, ""),
			time.Now().Add(closeFrameDeadline))

		<-c.turn
	default:
	}

	err := c.conn.Close()
	if err != nil {
		return fmt.Errorf("close websocket: %w", err)
	}

	return nil
}

// ping sends a ping control message to the client.
func (c *threadSafeConn) ping() error {
	err := c.write(writeDeadline, func(conn writeConn) error { return conn.WriteMessage(websocket.PingMessage, nil) })
	if err != nil {
		return fmt.Errorf("write websocket ping: %w", err)
	}

	return nil
}

// write runs one write on the connection, alone, with a fresh deadline that is set right before it. A deadline stays
// on the connection after the write, so every writer (messages and control frames) sets its own: none runs on the
// one that an earlier write left behind. The timeout covers the wait for the turn too: a write behind a stuck ping
// fails when its timeout ends, and what the wait used is not given back to the network write.
func (c *threadSafeConn) write(timeout time.Duration, send func(writeConn) error) error {
	// real time on purpose: a network deadline is enforced by the runtime poller, not by clock.Now (which a program
	// may pin). The service closes a client that misses its own timeout, this deadline ends the write that the
	// close would otherwise have to interrupt.
	//nolint:forbidigo // network write deadline uses Go runtime poller clock
	deadline := time.Now().Add(timeout)

	select {
	case c.turn <- struct{}{}:
	default:
		// the turn is taken: wait for it, for no longer than the timeout
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case c.turn <- struct{}{}:
		case <-timer.C:
			return fmt.Errorf("waiting for the turn to write: %w", os.ErrDeadlineExceeded)
		}
	}

	defer func() { <-c.turn }()

	//nolint:errcheck // best-effort socket deadline update
	_ = c.conn.SetWriteDeadline(deadline)

	return send(c.conn)
}

// WithPingInterval sets the period of the keep-alive pings; zero or less keeps the default of one second. The relay
// uses the default; the option is for an embedder whose proxies or load balancers drop a quiet connection sooner.
func WithPingInterval(interval time.Duration) WSOption {
	return func(f *WSFlagChange) { f.pingInterval = interval }
}

// WithAllowedOrigins lets a browser open the stream from the given origins (scheme://host[:port]) next to the origin
// of the relay itself; "*" lets every origin in. Scheme and host are compared without case and an explicit default
// port (:443 for https, :80 for http) is dropped, as a browser never sends one. A request with no Origin header (not a
// browser) is always accepted. Without this option only the origin of the relay is.
func WithAllowedOrigins(origins []string) WSOption {
	return func(f *WSFlagChange) {
		f.allowedOrigins = make([]string, len(origins))
		for i, origin := range origins {
			f.allowedOrigins[i] = normalizeOrigin(origin)
		}
	}
}

// NewWsFlagChange is the constructor to create a new controller to handle websocket
// request to be notified about flag changes.
func NewWsFlagChange(
	websocketService stream.WebsocketService,
	flagsetManager service.FlagSetResolver,
	opts ...WSOption,
) *WSFlagChange {
	handler := &WSFlagChange{
		websocketService: websocketService,
		flagsetManager:   flagsetManager,
		pingInterval:     defaultPingInterval,
	}

	for _, opt := range opts {
		opt(handler)
	}

	handler.upgrader = websocket.Upgrader{CheckOrigin: handler.checkOrigin, WriteBufferSize: writeBufferBytes}

	return handler
}

// LegacyHandler is the entry point for the websocket endpoint to get notified when a flag has been edited.
func (f *WSFlagChange) LegacyHandler(w http.ResponseWriter, r *http.Request) error {
	// This handler is deprecated and we keep it for the documentation.
	return f.Handler(w, r)
}

// Handler is the entry point for the websocket endpoint to get notified when a flag has been edited.
func (f *WSFlagChange) Handler(w http.ResponseWriter, r *http.Request) error {
	// The flagset is resolved before the upgrade, so a failure is a plain HTTP error.
	apiKey := helper.StreamAPIKey(r)

	flagsetName, err := helper.RequestFlagSetName(r.Context(), f.flagsetManager, apiKey)
	if err != nil {
		return fmt.Errorf(
			"binding the request of the flag change websocket: %w",
			helper.NewHTTPError(http.StatusBadRequest, err.Error()),
		)
	}

	conn, err := f.upgrader.Upgrade(w, r, nil)
	if err != nil {
		// the upgrader sent the error response (a 400 or a 426): only the access log has the reason.
		requestlog.RecordError(r.Context(), err)

		return nil
	}
	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = conn.Close() }()

	conn.SetReadLimit(maxReadBytes)

	// Wrap the connection so that all writes (ping loop + flag-change broadcast)
	// are serialized through a single mutex. gorilla/websocket only supports one
	// concurrent writer.
	safeConn := newThreadSafeConn(conn)

	if apiKey == "" {
		f.websocketService.RegisterAnonymous(safeConn, flagsetName)
	} else {
		f.websocketService.RegisterKeyed(safeConn, flagsetName, apiKey)
	}

	defer f.websocketService.Deregister(safeConn)

	// Re-check after registration so a withdrawal or revocation racing with setup closes the connection.
	current, nameErr := f.flagsetManager.FlagSetName(apiKey)
	if nameErr != nil || current != flagsetName {
		return nil
	}

	if apiKey != "" {
		// from here a revocation reaches the connection, and until here no change did: it receives its changes now
		if !f.websocketService.Activate(safeConn) {
			return nil
		}
	}

	// the connection is registered and held: the state it is given is read now, and no message of that state or of an
	// older one is written to it (the service writes nothing before this call)
	f.websocketService.Baseline(safeConn, f.snapshot(apiKey))

	logger := requestlog.From(r.Context())
	logger.LogAttrs(
		r.Context(),
		slog.LevelDebug,
		"registering new websocket connection",
		slog.Any("connection", conn),
	)

	// Create context for cancellation
	ctx, cancel := context.WithCancel(r.Context())

	// the end of the request (the drain of the shutdown, a revocation) ends the read below
	//nolint:errcheck // best-effort close during teardown or error rollback
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	// the ping loop belongs to the connection: the handler ends it and waits for it before it deregisters and releases
	// the connection, so no goroutine outlives its connection. The wait is bounded: the cancel closes the connection,
	// which fails a ping at once, and a ping has a write deadline anyway.
	var pings sync.WaitGroup

	defer func() {
		cancel()
		pings.Wait()
	}()

	// a panic of a ping is logged once and ends the keep-alive of this connection only (see ping): the connection is not
	// closed then, it just gets no more pings, and its read deadline closes it when the client sends nothing for the
	// read deadline (the same as before the loop ran on pkgs/poller)
	pings.Go(func() {
		panicguard.Run(ctx, "websocket ping", func() { f.pingPongLoop(ctx, safeConn) })
	})

	const readDeadline = 60 * time.Second

	conn.SetPongHandler(func(string) error {
		// real time on purpose: a network deadline is enforced by the runtime poller, not by clock.Now.
		//nolint:forbidigo,errcheck // runtime poller clock; best-effort deadline update
		_ = conn.SetReadDeadline(time.Now().Add(readDeadline))

		return nil
	})

	//nolint:forbidigo,errcheck // runtime poller clock; best-effort deadline update
	_ = conn.SetReadDeadline(time.Now().Add(readDeadline))
	for {
		// ReadMessage is needed to process control messages like pongs and close messages.
		_, _, readMessageErr := conn.ReadMessage()
		if readMessageErr != nil {
			logger.LogAttrs(r.Context(), slog.LevelDebug,
				"closing websocket connection",
				slogkit.Err(readMessageErr),
				slog.Any("connection", conn),
			)

			return nil
		}
	}
}

// checkOrigin accepts a request that is not from a browser (no Origin header), one from the origin of the relay itself
// and one from an allowed origin. The relay knows its own scheme only for a connection that is TLS: then the origin
// must be https. Behind a TLS-terminating proxy the relay sees plain HTTP (and nothing it trusts says otherwise), so
// both schemes are taken for the host of the relay; an operator who wants it strict lists the https origin in
// allowedOrigins.
func (f *WSFlagChange) checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}

	origin = normalizeOrigin(origin)

	for _, allowed := range f.allowedOrigins {
		if allowed == "*" || allowed == origin {
			return true
		}
	}

	parsed, err := url.Parse(origin)
	if err != nil || !isOriginURL(parsed) || r.Host == "" {
		return false
	}

	if !strings.EqualFold(parsed.Host, normalizeHost(r.Host, r.TLS != nil)) {
		return false
	}

	if r.TLS != nil {
		return parsed.Scheme == schemeHTTPS
	}

	return parsed.Scheme == schemeHTTP || parsed.Scheme == schemeHTTPS
}

// isOriginURL reports whether parsed has the exact shape scheme://host[:port] with no userinfo, path, query, fragment,
// or opaque part.
func isOriginURL(parsed *url.URL) bool {
	return parsed.Host != "" && parsed.User == nil && parsed.Path == "" &&
		parsed.RawQuery == "" && parsed.Fragment == "" && parsed.Opaque == ""
}

// normalizeOrigin lower-cases the scheme and the host of an origin and drops the port that is the default of the scheme
// (a browser never sends it); anything that is not scheme://host[:port] is only lower-cased.
func normalizeOrigin(origin string) string {
	parsed, err := url.Parse(origin)
	if err != nil || !isOriginURL(parsed) || (parsed.Scheme != schemeHTTP && parsed.Scheme != schemeHTTPS) {
		return strings.ToLower(origin)
	}

	scheme := strings.ToLower(parsed.Scheme)
	host := strings.ToLower(parsed.Hostname())

	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}

	port := parsed.Port()

	isDefault := (scheme == schemeHTTPS && port == "443") || (scheme == schemeHTTP && port == "80")
	if port != "" && !isDefault {
		host += ":" + port
	}

	return scheme + "://" + host
}

// normalizeHost is the Host header of the relay as an origin writes it: lower case, without the default port of the
// scheme of the connection.
func normalizeHost(host string, tls bool) string {
	scheme := schemeHTTP
	if tls {
		scheme = schemeHTTPS
	}

	return strings.TrimPrefix(normalizeOrigin(scheme+"://"+host), scheme+"://")
}

// snapshot is the order of the configuration that the flag set of the key serves now, zero when it is not known.
func (f *WSFlagChange) snapshot(apiKey string) uint64 {
	set, err := f.flagsetManager.FlagSet(apiKey)
	if err != nil || set == nil || set.Capabilities().Versioned == nil {
		return 0
	}

	return set.Capabilities().Versioned.ConfigSnapshot()
}

// pingPongLoop is a keep-alive call to the client.
// It calls the client to ensure that the connection is still active.
// If the ping is not working we are closing the session.
func (f *WSFlagChange) pingPongLoop(ctx context.Context, conn *threadSafeConn) {
	// Ping interval duration (fall back to the default for a zero-valued struct
	// so time.NewTicker never panics on a non-positive duration).
	pingInterval := f.pingInterval
	if pingInterval <= 0 {
		pingInterval = defaultPingInterval
	}
	// Websocket ping fires every pingInterval (no jitter, no backoff, first ping after one interval) on the ticker of
	// pkgs/poller and stops with the request context; a panicking ping is logged once and ends the loop.
	ticks, stopTicks := poller.NewTicker(pingInterval)
	defer stopTicks()

	err := poller.Run(ctx, &poller.Config{Ticks: ticks}, func(ctx context.Context) error {
		return f.ping(ctx, conn)
	})
	if err != nil {
		requestlog.From(ctx).DebugContext(ctx, "stopping ping pong loop")
	}
}

// ping sends one ping; it returns [poller.ErrStop] when the loop is over.
func (*WSFlagChange) ping(ctx context.Context, conn *threadSafeConn) error {
	// a tick that is ready when the request ends must not win against the end of it: the stream is over
	if ctx.Err() != nil {
		requestlog.From(ctx).DebugContext(ctx, "stopping ping pong loop")

		return poller.ErrStop
	}

	// Send a ping message to the client. A panic is logged once (one record, not one per tick: pkgs/poller would go on
	// at the ping interval, with no backoff on a ticker) and ends the loop, as the guard around the whole loop did.
	var err error

	panicErr := panicguard.Call(ctx, "websocket ping", func() { err = conn.ping() })
	if panicErr != nil {
		return poller.ErrStop
	}

	if errors.Is(err, websocket.ErrCloseSent) || (err != nil && ctx.Err() != nil) {
		// the close handshake finished between the tick and the ping, or the end of the request closed the
		// connection under the write (it cancels the context before it closes): a clean close, not a failed ping
		requestlog.From(ctx).DebugContext(ctx, "stopping ping pong loop")

		return poller.ErrStop
	}

	if err != nil {
		requestlog.From(ctx).LogAttrs(ctx, slog.LevelDebug,
			"closing websocket connection",
			slogkit.Err(err),
			slog.Any("connection", conn),
		)

		return poller.ErrStop
	}

	return nil
}
