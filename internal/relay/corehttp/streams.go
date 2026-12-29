package corehttp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/pprof"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// ErrNotStarted is returned by [Streams.AwaitStarted] when ctx ended before the workers started.
var ErrNotStarted = errors.New("corehttp: the stream workers did not start")

// ErrNotStopped is returned by [Streams.Close] when a stream service did not finish its last delivery before the
// context ended. The worker ends, and closes its service, as soon as that delivery returns.
var ErrNotStopped = errors.New("corehttp: the stream workers did not stop")

// StreamsConfig configures [NewStreamsWith].
type StreamsConfig struct {
	// Websocket and SSE are the services of the streams.
	Websocket stream.WebsocketService
	SSE       stream.SSEService
	// Labels is the context whose profiler labels the workers keep; nil means none.
	Labels context.Context //nolint:containedctx // only its profiler labels are read
	// Limiter caps and drains the open streams; nil makes a limiter without a cap.
	Limiter *stream.Limiter
	// Label is the value of the pprof label of the workers; it tells the goroutines of one Streams apart.
	Label string
}

// Streams are the SSE and websocket services of the streams of flag changes. A core calls [Streams.Broadcast] for
// every change (set it as the Broadcast of the dependencies of the core), and the server serves the connections.
// A change never waits for a client: each service has its own worker and queue, so a stalled websocket delays
// neither the core nor the SSE clients.
type Streams struct {
	ws   stream.WebsocketService
	sse  stream.SSEService
	lane [2]*lane
	// reaper closes the websocket connections that Revalidate took out of the list, away from the swap.
	reaper *reaper
	// limiter caps the open streams of the replica; the server asks it for a slot, the shutdown drains it.
	limiter *stream.Limiter
	log     *slog.Logger
	// publicClosed is set by [Streams.Revalidate] while the runtime has no public flags: the changes of the public flag
	// set that are still queued then are not sent, so that no client without a key gets one after its access ended.
	publicClosed atomic.Bool
}

// Transports say which change streams a relay serves.
type Transports struct {
	SSE, Websocket bool
}

// ClientCounts are the clients connected to each stream service.
type ClientCounts struct {
	Websocket, SSE int
}

// DropCounts are the flag set changes that a stream service lost to a panic in its send, by service.
type DropCounts struct {
	Websocket, SSE uint64
}

// lane is the queue and the worker of one stream service. The queue holds one entry per flag set: a new change of a
// set is merged into the entry that waits, so the queue is bounded by the number of flag sets and a set never loses
// its newest state.
type lane struct {
	pending map[string]*flagruntime.Change
	wake    chan struct{}
	stop    chan struct{}
	done    chan struct{}
	// started is closed when the worker entered its run loop.
	started chan struct{}
	send    func(*flagruntime.Change)
	onPanic func(string)
	order   []string
	dropped atomic.Uint64
	sent    atomic.Uint64
	mu      sync.Mutex
	closed  bool
}

// keyState is what a diff says of one flag: its value before and after.
type keyState struct {
	before, after       flagdef.Flag
	hadBefore, hasAfter bool
}

// NewStreams returns the streams of both transports on the stream package services, built with its options. The
// workers carry the profiler labels of labels, so that what started them can find them (a leak test lists them by
// label).
func NewStreams(labels context.Context, opts ...stream.Option) *Streams {
	return NewStreamsFor(labels, Transports{SSE: true, Websocket: true}, opts...)
}

// NewStreamsFor is [NewStreams] for the transports that are on: a transport that is off gets no service, no worker
// and no queue.
func NewStreamsFor(labels context.Context, enabled Transports, opts ...stream.Option) *Streams {
	var limiter *stream.Limiter
	// no transport on: no limiter either
	if enabled.SSE || enabled.Websocket {
		limiter = stream.NewLimiter(opts...)
	}

	cfg := &StreamsConfig{Labels: labels, Limiter: limiter}

	if enabled.Websocket {
		// both services count in the limiter the events that a client skipped because it had a newer state
		cfg.Websocket = stream.NewWebsocketBroker(append(slices.Clone(opts), stream.WithLimiter(limiter))...)
	}

	if enabled.SSE {
		// the SSE service counts in the limiter what the metrics of the streams report
		cfg.SSE = stream.NewSSEBroker(append(slices.Clone(opts), stream.WithLimiter(limiter))...)
	}

	return NewStreamsWith(cfg)
}

// NewStreamsWith returns the streams on the given services and starts the workers. A nil service is a transport that
// is off. Call [Streams.Close] to stop them.
func NewStreamsWith(cfg *StreamsConfig) *Streams {
	var baseLog *slog.Logger
	if cfg.Labels != nil {
		baseLog = logctx.From(cfg.Labels)
	}

	out := &Streams{
		ws:      cfg.Websocket,
		sse:     cfg.SSE,
		limiter: cfg.Limiter,
		log:     logctx.Component(nilguard.LoggerOrDiscard(baseLog), "streams"),
	}
	if out.limiter == nil && (cfg.SSE != nil || cfg.Websocket != nil) {
		out.limiter = stream.NewLimiter()
	}

	if cfg.Websocket != nil {
		startWebsocket(out, cfg)
	}

	if cfg.SSE != nil {
		startSSE(out, cfg)
	}

	return out
}

func startWebsocket(out *Streams, cfg *StreamsConfig) {
	out.reaper = startReaper(cfg.Labels, cfg.Label+"/reaper")
	out.lane[0] = startLane(cfg.Labels, cfg.Label+"/websocket", func(change *flagruntime.Change) {
		// a change of a setting of the relay that no client reads (the span attributes of a flag) is not told
		seen, _ := clientVisible(change)

		// a merged change that undid itself has nothing to tell: the diff is the websocket message
		if !seen.Diff.HasDiff() {
			return
		}

		out.ws.BroadcastChange(seen.FlagSet, seen.Snapshot, seen.Diff)
	}, func(flagSet string) {
		out.reaper.offer(out.ws.DisconnectFlagSet(flagSet))
	})
}

func startSSE(out *Streams, cfg *StreamsConfig) {
	out.lane[1] = startLane(cfg.Labels, cfg.Label+"/sse", func(change *flagruntime.Change) {
		if _, relayOnly := clientVisible(change); relayOnly {
			return
		}

		// a change that undid itself still tells the client to fetch again: it may have fetched the flag meanwhile
		// the SSE service fails only when it can not encode its fixed event, it has nothing to tell the core
		var config stream.ConfigIdentity
		if change.Config != nil {
			config = stream.ConfigIdentity{
				ETag: change.Config.ETag, ModifiedAt: change.Config.ModifiedAt, Stamp: change.Config.Stamp,
			}
		}

		config.Snapshot = change.Snapshot

		//nolint:errcheck // best-effort config-change broadcast on stream service
		_ = out.sse.BroadcastConfigChange(change.FlagSet, config)
	}, func(flagSet string) {
		out.sse.DisconnectFlagSet(flagSet)
	})
}

// Limiter is the cap of the open streams: the server takes a slot from it for every stream. It is nil when both
// transports are off.
func (s *Streams) Limiter() *stream.Limiter { return s.limiter }

// Drain makes the replica refuse new streams and ends the open ones one by one over the window, so that their clients
// reconnect elsewhere at different moments. wait is the wait of the shutdown; the waits add up to the window. See
// [stream.Limiter.Drain].
func (s *Streams) Drain(
	ctx context.Context,
	window time.Duration,
	wait func(context.Context, time.Duration) error,
) error {
	err := s.limiter.Drain(ctx, window, wait)
	if err != nil {
		return fmt.Errorf("draining the change streams: %w", err)
	}

	return nil
}

// Revalidate gives an open stream the rights of a new request. It closes the streams of the clients without a key
// when the runtime has no public flags anymore, and the streams of the clients with a key that does not route to the
// flag set of their stream anymore (the key was removed or rotated, the flag set was withdrawn or the key moved to
// another flag set). A key that is still valid is not touched, so a rotation with an overlap disconnects nobody. Set
// it as the AfterSwap hook of the core: it runs before the changes of the swap are queued, so a closed client gets
// none of them. It never waits for a client: the clients are out of the lists when it returns, and the sockets are
// closed by a worker of their own.
func (s *Streams) Revalidate(ctx context.Context, current *flagruntime.Runtime) {
	keep := ""
	if current.Public != nil {
		keep = flagruntime.PublicName
	}

	s.publicClosed.Store(keep == "")

	if keep == "" {
		// what waits for the clients without a key is dropped with them: nothing queued before the withdrawal can
		// reach a client that connects after the public flags are back
		for _, l := range s.lanes() {
			l.discard(flagruntime.PublicName)
		}
	}

	ctx = logctx.With(ctx, s.log)

	if s.ws != nil {
		panicguard.Run(ctx, "corehttp revalidate websocket anonymous", func() {
			s.reaper.offer(s.ws.DisconnectAnonymous(keep))
		})
	}

	if s.sse != nil {
		panicguard.Run(ctx, "corehttp revalidate sse anonymous", func() {
			s.sse.DisconnectAnonymous(keep)
		})
	}

	routes := func(yield func(string, string) bool) {
		for key, set := range current.ByKey {
			if !yield(key, set.Name) {
				return
			}
		}
	}

	if s.sse != nil {
		panicguard.Run(ctx, "corehttp revalidate sse revoked", func() {
			s.sse.DisconnectRevoked(routes)
		})
	}

	if s.ws != nil {
		panicguard.Run(ctx, "corehttp revalidate websocket revoked", func() {
			s.reaper.offer(s.ws.DisconnectRevoked(routes))
		})
	}
}

// Connected is the number of clients connected to each stream service.
func (s *Streams) Connected() ClientCounts {
	var counts ClientCounts

	if s.ws != nil {
		counts.Websocket = s.ws.Connections()
	}

	if s.sse != nil {
		counts.SSE = s.sse.Connections()
	}

	return counts
}

// Stats returns the counts of the limiter with the registered clients of each transport: the clients that a change
// published now reaches. A stream holds its slot (Open) before it is registered, so a test or an operator that waits
// to publish waits on Registered.
func (s *Streams) Stats() stream.Stats {
	stats := s.limiter.Stats()
	counts := s.Connected()
	stats.Registered[stream.TransportSSE] = int64(counts.SSE)
	stats.Registered[stream.TransportWebsocket] = int64(counts.Websocket)

	return stats
}

// Broadcast queues the change of a flag set for the clients connected to it and returns at once. A change that
// changes no flag is not queued. Changes of one flag set that wait together are merged into one (the SSE event only
// tells the client to fetch again, the websocket message carries the diff, so the diffs are merged to their net
// effect). When more flag sets wait than the bound, the oldest is dropped and counted.
func (s *Streams) Broadcast(change flagruntime.Change) {
	if !change.Diff.HasDiff() || (change.FlagSet == flagruntime.PublicName && s.publicClosed.Load()) {
		return
	}

	for _, l := range s.lanes() {
		l.offer(&change)
	}
}

// WebsocketStats returns the counters of the broadcast to the websocket clients: writes, timeouts, slow clients closed.
// It is the zero value when the websocket is off.
func (s *Streams) WebsocketStats() stream.WebsocketStats {
	if s.ws == nil {
		return stream.WebsocketStats{}
	}

	return s.ws.Stats()
}

// Sent returns the number of flag set changes that the lane of the transport handed to its service, whatever the
// clients did with them. A change that was broadcast is merged with the next one of its flag set until the lane takes
// it, so a caller that must not have two changes merged waits for this count to reach the change before it
// publishes the next.
func (s *Streams) Sent(transport stream.Transport) uint64 {
	idx := 0 // lane[0] is the websocket lane, lane[1] the SSE lane
	if transport == stream.TransportSSE {
		idx = 1
	}

	if l := s.lane[idx]; l != nil {
		return l.sent.Load()
	}

	return 0
}

// Dropped returns the number of flag set changes that a service lost because its send panicked. The queues never drop
// a change for being full: a flag set waits as one merged entry.
func (s *Streams) Dropped() DropCounts {
	var drops DropCounts

	if s.lane[0] != nil {
		drops.Websocket = s.lane[0].dropped.Load()
	}

	if s.lane[1] != nil {
		drops.SSE = s.lane[1].dropped.Load()
	}

	return drops
}

// Close stops the workers, then closes the SSE service and the websocket service, all within ctx. It returns when
// both ended or when ctx ends first, whichever is first; a worker that is stuck in a delivery ends when the delivery
// returns (it is not cancelled), and the error says so (it wraps [ErrNotStopped]). The services close also when the
// wait ended early, the websocket service last: the changes that its writers hold are given to the clients first,
// within ctx, and the clients that do not take them are closed with the rest. A service that did not finish closing
// within ctx is named in the error.
func (s *Streams) Close(ctx context.Context) error {
	lanes := s.lanes()
	dones := make([]chan struct{}, 0, len(lanes)+1)

	for _, l := range lanes {
		l.close()

		dones = append(dones, l.done)
	}

	if s.reaper != nil {
		s.reaper.close()

		dones = append(dones, s.reaper.done)
	}

	var errs []error

	stopped := true

	for _, done := range dones {
		select {
		case <-done:
		case <-ctx.Done():
			stopped = false

			errs = append(errs, fmt.Errorf("%w: %w", ErrNotStopped, context.Cause(ctx)))
		}

		if !stopped {
			break
		}
	}

	if stopped && s.ws != nil {
		// the changes that the workers handed over reach the clients that take them, within the budget of ctx; a
		// client that does not is closed by the service with the rest
		//nolint:errcheck // wait stops on shutdown context; result cannot change drain path
		_ = s.ws.WaitIdle(ctx)
	}

	if s.sse != nil {
		errs = append(errs, s.sse.Close(ctx))
	}

	if s.ws != nil {
		errs = append(errs, s.ws.Close(ctx))
	}

	return errors.Join(errs...)
}

// AwaitStarted returns once the two workers entered their run loops, or when ctx ends first.
func (s *Streams) AwaitStarted(ctx context.Context) error {
	for _, l := range s.lanes() {
		select {
		case <-l.started:
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrNotStarted, ctx.Err())
		}
	}

	return nil
}

// lanes are the queues of the transports that are on.
func (s *Streams) lanes() []*lane {
	out := make([]*lane, 0, len(s.lane))

	for _, l := range s.lane {
		if l != nil {
			out = append(out, l)
		}
	}

	return out
}

func startLane(labels context.Context, label string, send func(*flagruntime.Change), onPanic func(string)) *lane {
	queue := &lane{
		pending: make(map[string]*flagruntime.Change), wake: make(chan struct{}, 1), stop: make(chan struct{}),
		done: make(chan struct{}), started: make(chan struct{}), send: send, onPanic: onPanic,
	}

	go func() {
		// done closes after the labels are restored: a closed worker is joined
		defer close(queue.done)

		pprof.Do(
			labelsOrBackground(labels),
			pprof.Labels("corehttp_streams", label),
			func(ctx context.Context) { queue.run(ctx) },
		)
	}()

	return queue
}

func (l *lane) offer(change *flagruntime.Change) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return
	}

	if queued, ok := l.pending[change.FlagSet]; ok {
		l.pending[change.FlagSet] = mergeChanges(queued, change)
	} else {
		queued := *change
		l.pending[change.FlagSet] = &queued
		l.order = append(l.order, change.FlagSet)
	}

	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// discard drops the change that waits for a flag set.
func (l *lane) discard(name string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if _, waiting := l.pending[name]; !waiting {
		return
	}

	delete(l.pending, name)

	l.order = slices.DeleteFunc(l.order, func(queued string) bool { return queued == name })
}

func (l *lane) close() {
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.closed {
		l.closed = true
		close(l.stop)
	}
}

// next takes the oldest queued change.
func (l *lane) next() (*flagruntime.Change, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.order) == 0 {
		return nil, false
	}

	name := l.order[0]
	l.order[0] = "" // the slot is no longer part of the queue: it must not hold the name
	l.order = l.order[1:]

	if len(l.order) == 0 {
		l.order = nil // the array that the queue walked through is not kept for the next change
	}

	change := l.pending[name]
	delete(l.pending, name)

	return change, true
}

func (l *lane) run(ctx context.Context) {
	close(l.started)

	for {
		select {
		case <-l.stop:
			return
		case <-l.wake:
		}

		for {
			select {
			case <-l.stop:
				return
			default:
			}

			change, ok := l.next()
			if !ok {
				break
			}

			// a send that panics loses this change for that client set only; the lane keeps running, the change is
			// counted, and clients of that flag set are disconnected so they reconnect and fetch fresh state
			if panicguard.Call(ctx, "corehttp stream send", func() { l.send(change) }) != nil {
				l.dropped.Add(1)

				if l.onPanic != nil {
					panicguard.Run(ctx, "corehttp stream disconnect after panic", func() {
						l.onPanic(change.FlagSet)
					})
				}
			}

			l.sent.Add(1)
		}
	}
}

// mergeChanges returns the change that has the net effect of the older change followed by the newer one. The
// generation, the snapshot and the removal flag are the newer ones.
func mergeChanges(older, newer *flagruntime.Change) *flagruntime.Change {
	states := map[string]*keyState{}

	record := func(diff *notifier.DiffCache) {
		for key, flag := range diff.Added {
			apply(states, key, false, nil, true, flag)
		}

		for key, flag := range diff.Deleted {
			apply(states, key, true, flag, false, nil)
		}

		for key, upd := range diff.Updated {
			apply(states, key, true, upd.Before, true, upd.After)
		}
	}

	record(&older.Diff)
	record(&newer.Diff)

	merged := *newer
	merged.Diff = notifier.DiffCache{
		Added:   map[string]flagdef.Flag{},
		Deleted: map[string]flagdef.Flag{},
		Updated: map[string]notifier.DiffUpdated{},
	}

	for key, state := range states {
		switch {
		case !state.hadBefore && state.hasAfter:
			merged.Diff.Added[key] = state.after
		case state.hadBefore && !state.hasAfter:
			merged.Diff.Deleted[key] = state.before
		case state.hadBefore && state.hasAfter:
			merged.Diff.Updated[key] = notifier.DiffUpdated{Before: state.before, After: state.after}
		}
	}

	return &merged
}

// apply folds one step of a flag into its state: the first step fixes the value before, the last one the value after.
func apply(states map[string]*keyState, key string, hadBefore bool, before flagdef.Flag, hasAfter bool,
	after flagdef.Flag,
) {
	state, ok := states[key]
	if !ok {
		state = &keyState{hadBefore: hadBefore, before: before}
		states[key] = state
	}

	state.hasAfter, state.after = hasAfter, after
}

// labelsOrBackground is the context whose profiler labels the workers keep: [pprof.Do] adds its own to them.
func labelsOrBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}

	return context.WithoutCancel(ctx)
}

// clientVisible returns the change as the clients of the streams see it: the flags that changed only in a setting of
// the relay that no client reads (see [flagdef.InternalFlag.SameForClients]) are not in its diff. relayOnly says that
// the change had updates and every one of them was of that kind: nothing is to be told then.
func clientVisible(change *flagruntime.Change) (*flagruntime.Change, bool) {
	var kept map[string]notifier.DiffUpdated

	for key, update := range change.Diff.Updated {
		before, okBefore := update.Before.(*flagdef.InternalFlag)
		after, okAfter := update.After.(*flagdef.InternalFlag)

		if !okBefore || !okAfter || !before.SameForClients(after) {
			continue
		}

		if kept == nil {
			kept = maps.Clone(change.Diff.Updated)
		}

		delete(kept, key)
	}

	if kept == nil {
		return change, false
	}

	view := *change
	view.Diff.Updated = kept

	return &view, !view.Diff.HasDiff()
}
