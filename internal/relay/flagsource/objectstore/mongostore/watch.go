package mongostore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The states of a watch ([WatchStatus.State]). The set is closed.
const (
	// WatchStarting is the state before the first stream is open.
	WatchStarting = "starting"
	// WatchWatching is the state of an open stream: a change of a collection is told at once.
	WatchWatching = "watching"
	// WatchRetrying is the state after a stream that failed or could not be opened (the server is down, or a network
	// fault): the watch opens it again after a pause that grows, and the polling goes on meanwhile.
	WatchRetrying = "retrying"
	// WatchPollingOnly is the state of a watch that the server refuses (the user has no changeStream privilege): the
	// polling alone finds the changes. The watch tries again at long intervals, in case the role is fixed.
	WatchPollingOnly = "polling-only"
	// WatchNotAvailable is the state of a watch that the server cannot serve (a standalone server, which has no change
	// streams): the polling alone finds the changes. The watch tries again at long intervals.
	WatchNotAvailable = "not-available"
	// WatchOff is the state of a connection whose watch is turned off (watch: false).
	WatchOff = "off"
	// WatchStopped is the state of a watch that ended with its context or with the store.
	WatchStopped = "stopped"
)

// The reasons of a state ([WatchStatus.Reason]). The set is closed; none holds an address or a message of the server.
const (
	// WatchReasonForbidden is the refusal of the server: not authorized to watch.
	WatchReasonForbidden = "forbidden"
	// WatchReasonStandalone is the answer of a server that is no replica set and no sharded cluster.
	WatchReasonStandalone = "standalone"
	// WatchReasonUnavailable is every other failure: the server or the network.
	WatchReasonUnavailable = "unavailable"
)

// Timing of the watch.
const (
	// watchBase is the pause between two streams (grown after failures): a server that closes every stream at once is
	// not asked in a loop.
	watchBase = time.Second
	// watchResetAfter is the number of failed streams in a row after which the next one starts at the current state.
	watchResetAfter = 3
	// watchLivedAnswers is the number of answers without an event after which the stream lives: the first one is the
	// batch that the stream was opened with.
	watchLivedAnswers = 2
	// watchMaxPause caps the pause after failures.
	watchMaxPause = time.Minute
	// watchDeniedPause is the pause between two attempts that the server refuses or cannot serve: a role or a
	// deployment is rarely changed while the relay runs, so one request in this time is the whole cost.
	watchDeniedPause = 5 * time.Minute
	// watchAwait is how long the server holds a read of the stream that has no event.
	watchAwait = 5 * time.Second
	// watchCloseBound bounds the close of a stream: a server that does not answer never holds the shutdown.
	watchCloseBound = 5 * time.Second
	// watchFloor is the share of a pause that the jitter never takes.
	watchFloor = 0.5
)

// The codes of the server that the watch tells apart: a change stream on a server that has none, and the failures from
// which a stream cannot resume (the history is gone, the stream cannot be resumed, the position is gone).
const (
	opIn                        = "$in"
	operationInvalidate         = "invalidate"
	operationDropDatabase       = "dropDatabase"
	codeChangeStreamUnsupported = 40573
	codeHistoryLost             = 286
	codeFatal                   = 280
	codeCappedPosition          = 136
)

// WatchStatus is what the watch of a store says about itself, for /info. It holds no address, no credential and no
// content of a collection.
type WatchStatus struct {
	// Since is the time of the last change of State.
	Since time.Time `json:"since,omitzero"`
	// State is one of the Watch constants.
	State string `json:"state"`
	// Reason says why the watch does not watch: one of the WatchReason constants; empty while it watches.
	Reason string `json:"reason,omitempty"`
	// Events counts the events that asked for a pass of the polling.
	Events uint64 `json:"events"`
	// Streams counts the streams that were opened, the first one included.
	Streams uint64 `json:"streams"`
	// Received counts the events that the server sent. The server sends only the events of the collections that the
	// store reads, so it is the load of the stream.
	Received uint64 `json:"received"`
}

// watchState is the shared status of the watch of a store.
type watchState struct {
	status WatchStatus
	mu     sync.Mutex
}

// watcher is one run of [Store.Watch].
type watcher struct {
	store   *Store
	changed func()
	log     *slog.Logger
	// token is the resume token of the last event of the stream, where the next one resumes; nil starts at the
	// current state. It lives in memory only.
	token    bson.Raw
	failures int
	// warned tells that the outage in progress has been said in the log.
	warned bool
}

// outcome is how one stream ended.
type outcome struct {
	err error
	// state and reason are the state that the end leads to when it is not a plain failure; empty for a failure.
	state, reason string
	// healthy tells that the stream lived: it gave an event, or the server answered a read of it that had no event.
	healthy bool
	// restart tells that the stream was ended on purpose, to open it again with the collections that the store reads
	// now: there is nothing to wait for.
	restart bool
}

func (w *watchState) set(state, reason string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.status.State == state && w.status.Reason == reason {
		return false
	}

	w.status.State, w.status.Reason, w.status.Since = state, reason, clock.Now()

	return true
}

func (w *watchState) snapshot() WatchStatus {
	w.mu.Lock()
	defer w.mu.Unlock()

	snapshot := w.status
	if snapshot.State == "" {
		snapshot.State = WatchStarting
	}

	return snapshot
}

func (w *watchState) received() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.status.Received++
}

func (w *watchState) count(events, streams uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.status.Events += events
	w.status.Streams += streams
}

// WatchStatus returns the state of the watch; [WatchStarting] before [Store.Watch] ran.
func (s *Store) WatchStatus() WatchStatus { return s.state.snapshot() }

// Watch follows the changes of the database and calls changed, without waiting for it, each time that a collection
// that the store reads has changed (or was dropped): the owner answers with a pass of its polling, so a change counts
// at once instead of at the next poll. It returns when ctx ends or the store is closed (so it is run in a goroutine of
// the owner, which waits for it), and never before.
//
// The watch is a hint and carries no state: an event is only a reason for a pass, which reads the whole collection,
// always the newest, so an event that arrives late, twice or out of order cannot put an older state in place, and the
// poll stays the safety net. It needs a replica set (or Atlas) and the changeStream privilege on the database.
//
// The stream resumes from the token of its last event, which is kept in memory only. A stream that cannot resume (the
// history is gone, the stream was invalidated, a failure that is not resumable) starts again at the current state and
// asks for a pass at once, because what changed in between is not known. A server that has no change streams is one
// warning and the state [WatchNotAvailable]; a refusal is one warning and [WatchPollingOnly]. A failure is retried
// after a pause that grows with the failures, with jitter, and is never an error of the store: the polling goes on.
//
// The context carries the logger ([logctx.From]). Every stream is the work of a background span of its own.
func (s *Store) Watch(ctx context.Context, changed func()) {
	ctx, stop := s.beginWatch(ctx)
	if ctx == nil {
		return
	}

	defer stop()

	w := &watcher{store: s, changed: changed, log: logctx.From(ctx)}

	for ctx.Err() == nil {
		out := w.guardedStream(ctx)
		if ctx.Err() != nil {
			break
		}

		if out.restart {
			continue
		}

		var waitErr error

		perr := panicguard.Call(ctx, "watch pause", func() {
			waitErr = s.wait(ctx, w.pause(ctx, out))
		})
		if perr != nil {
			if ctx.Err() != nil {
				break
			}

			if poller.Wait(ctx, min(s.timeout, watchCloseBound), nil) != nil {
				break
			}

			continue
		}

		if waitErr != nil {
			break
		}
	}

	s.state.set(WatchStopped, "")
}

// beginWatch registers the watch with the store, so that Close ends it. It returns a nil context for a store that is
// closed already.
func (s *Store) beginWatch(ctx context.Context) (context.Context, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, nil
	}

	ctx, cancel := context.WithCancel(ctx)
	id := s.nextWatch
	s.nextWatch++
	s.watches[id] = cancel

	return ctx, func() {
		cancel()
		s.mu.Lock()
		delete(s.watches, id)
		s.mu.Unlock()
	}
}

// wait is the pause between streams: the Wait of the config, a timer by default.
func (s *Store) wait(ctx context.Context, d time.Duration) error {
	if s.pause != nil {
		return s.pause(ctx, d, nil)
	}

	err := poller.Wait(ctx, d, nil)
	if err != nil {
		return fmt.Errorf("watch pause: %w", err)
	}

	return nil
}

// rand is the jitter source of the watch.
func (s *Store) rand() float64 {
	if s.jitter != nil {
		return s.jitter()
	}

	return jitter.Fraction()
}

// serve records that the store reads the collection: the watch asks for a pass only for those.
func (s *Store) serve(collection string) {
	s.mu.Lock()
	_, known := s.served[collection]
	s.served[collection] = struct{}{}
	s.mu.Unlock()

	if known {
		return
	}

	// a stream that does not name it is opened again, at its token, with the pipeline that does
	select {
	case s.grown <- struct{}{}:
	default:
	}
}

// takeServed returns the names of the collections that the store reads, sorted, and forgets the signal that one was
// added: the stream that is opened with them names them all.
func (s *Store) takeServed() []string {
	select {
	case <-s.grown:
	default:
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Sorted(maps.Keys(s.served))
}

func (s *Store) serves(collection string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, found := s.served[collection]

	return found
}

// guardedStream is [watcher.stream] under a recover: the unit of work of the loop is one stream. A panic is a failed
// stream (it is logged, and the pause that grows with the failures follows), so the watch goes on and the polling
// stays the safety net.
func (w *watcher) guardedStream(ctx context.Context) outcome {
	var out outcome

	perr := panicguard.Call(ctx, "watch stream", func() { out = w.stream(ctx) })
	if perr != nil {
		return outcome{err: perr}
	}

	return out
}

// stream opens one stream and reads it until it ends. The span is the work of the attempt to open it: it ends when the
// stream is established or has failed.
func (w *watcher) stream(ctx context.Context) outcome {
	store := w.store
	names := store.takeServed()

	spanName, spanOpts := tracing.Background(
		tracing.ComponentFlagSource,
		"mongodb watch",
		trace.WithAttributes(attribute.String("server.address", store.hosts)),
	)
	spanCtx, span := store.tracing.Tracer().Start(ctx, spanName, spanOpts...)

	// the bound is for the opening of the stream: the stream itself lives until the context of the watch ends
	openCtx, cancel := context.WithTimeout(spanCtx, store.timeout)
	changes, err := store.database.Watch(openCtx, pipelineOf(names), w.options())

	cancel()

	if err != nil {
		span.SetAttributes(attribute.String("semaphore.watch.state", WatchRetrying))
		span.End()

		return w.failed(err)
	}

	span.SetAttributes(attribute.String("semaphore.watch.state", WatchWatching))
	span.End()

	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), min(store.timeout, watchCloseBound))
		defer closeCancel()

		errlog.Warn(ctx, "Close", changes.Close(closeCtx))
	}()

	store.state.count(0, 1)

	if store.state.set(WatchWatching, "") {
		w.log.LogAttrs(ctx, slog.LevelInfo, "the MongoDB watch is open", store.where()...)
	}

	if w.token == nil {
		// what changed since the last read, or before the stream was open, is not known: ask for a pass
		w.nudge()

		// from here on a failed stream resumes where this one began
		w.token = bytes.Clone(changes.ResumeToken())
	}

	return w.read(ctx, changes)
}

func (w *watcher) options() *options.ChangeStreamOptionsBuilder {
	opts := options.ChangeStream().SetMaxAwaitTime(watchAwait)
	if w.token != nil {
		opts.SetResumeAfter(w.token)
	}

	return opts
}

// pipelineOf is what the server does with the events before it sends them: only the events of the collections that the
// store reads (and the ones that end the stream) are sent, and only the fields that [watcher.take] reads, never the
// document. The resume token is the field _id of an event, and stays.
func pipelineOf(collections []string) mongo.Pipeline {
	names := make(bson.A, 0, len(collections))
	for _, name := range collections {
		names = append(names, name)
	}

	return mongo.Pipeline{
		{{Key: stageMatch, Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "ns.coll", Value: bson.D{{Key: opIn, Value: names}}}},
			bson.D{{Key: "to.coll", Value: bson.D{{Key: opIn, Value: names}}}},
			bson.D{
				{
					Key:   "operationType",
					Value: bson.D{{Key: opIn, Value: bson.A{operationInvalidate, operationDropDatabase}}},
				},
			},
		}}}}},
		{{Key: stageProject, Value: bson.D{
			{Key: "_id", Value: 1}, {Key: "operationType", Value: 1}, {Key: "ns", Value: 1}, {Key: "to", Value: 1},
		}}},
	}
}

// read follows the events of a stream until it ends. The stream is ended on purpose when the store reads a collection
// that the pipeline of the stream does not name.
func (w *watcher) read(ctx context.Context, changes *mongo.ChangeStream) outcome {
	var out outcome

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	restart, joinGrowth := w.restartOnGrowth(streamCtx, cancel)
	defer joinGrowth()

	for empty := 0; ; {
		if changes.TryNext(streamCtx) {
			w.store.state.received()
			w.healthy(&out)

			if w.take(changes.Current) {
				w.token = bytes.Clone(changes.ResumeToken())
			}

			continue
		}

		if streamCtx.Err() != nil || changes.Err() != nil || changes.ID() == 0 {
			break
		}

		// The first answer without an event is the batch that the stream was opened with; the second is the server
		// answering a read of the open stream: it lives.
		empty++
		if empty >= watchLivedAnswers {
			w.healthy(&out)
		}
	}

	joinGrowth() // the watcher of the growth is over: it can neither set restart nor take the signal after this

	if restart.Load() && ctx.Err() == nil {
		out.restart = true

		return out
	}

	err := changes.Err()
	if err == nil || ctx.Err() != nil {
		return out // the server ended the stream (an invalidation, a close): it is opened again
	}

	failed := w.failed(err)
	failed.healthy = out.healthy

	return failed
}

// restartOnGrowth ends the stream (it cancels its context) when the store reads a collection that the pipeline of the
// stream does not name, and tells that it did. The returned function stops the watcher and waits until it has
// returned; it may be called more than once.
func (w *watcher) restartOnGrowth(ctx context.Context, cancel context.CancelFunc) (*atomic.Bool, func()) {
	var (
		restart atomic.Bool
		wg      sync.WaitGroup
	)

	watchCtx, stopWatch := context.WithCancel(ctx)

	wg.Go(func() {
		select {
		case <-w.store.grown:
			restart.Store(true)
			cancel()
		case <-watchCtx.Done():
		}
	})

	return &restart, func() {
		stopWatch()
		wg.Wait()
	}
}

// healthy records that the stream lives: the failures and the outage that came before it are over.
func (w *watcher) healthy(out *outcome) {
	if out.healthy {
		return
	}

	out.healthy = true
	w.failures = 0
	w.warned = false
}

// take handles one event: a reason for a pass when it is about a collection that the store reads (the one that is
// renamed, or the one that is renamed over), or about the database. The content of the event is never looked at. It
// returns false for an event that ends the stream for good (an invalidation): there is nothing to resume after it.
func (w *watcher) take(event bson.Raw) bool {
	operation, _ := event.Lookup("operationType").StringValueOK()
	collection, _ := event.Lookup("ns", "coll").StringValueOK()
	target, _ := event.Lookup("to", "coll").StringValueOK()

	if operation == operationInvalidate {
		w.token = nil // an invalidated stream cannot be resumed: the next one starts at the current state

		w.nudge()

		return false
	}

	if collection == "" || w.store.serves(collection) || (target != "" && w.store.serves(target)) {
		w.nudge()
	}

	return true
}

func (w *watcher) nudge() {
	w.store.state.count(1, 0)
	w.changed()
}

// failed classifies the failure of a stream, and forgets the resume token of a stream that cannot resume.
func (w *watcher) failed(err error) outcome {
	switch {
	case commandCode(err) == codeChangeStreamUnsupported:
		return outcome{err: err, state: WatchNotAvailable, reason: WatchReasonStandalone}
	case mongoclient.Refused(err):
		return outcome{err: err, state: WatchPollingOnly, reason: WatchReasonForbidden}
	}

	switch commandCode(err) {
	case codeHistoryLost, codeFatal, codeCappedPosition:
		w.token = nil // the history is gone: start at the current state, and ask for a pass
	}

	return outcome{err: err}
}

// commandCode is the code of the error of a command of the server, zero for any other error.
func commandCode(err error) int {
	command, isCommand := errors.AsType[mongo.CommandError](err)
	if !isCommand {
		return 0
	}

	return int(command.Code)
}

// pause is the time to wait before the next stream, and records the state the outcome leads to.
func (w *watcher) pause(ctx context.Context, out outcome) time.Duration {
	store := w.store

	if out.state != "" {
		if store.state.set(out.state, out.reason) {
			w.warnNotWatching(ctx, out)
		}

		w.failures = 0

		denied := poller.Backoff{Base: watchDeniedPause, Max: watchDeniedPause, Floor: watchFloor, Rand: store.rand}

		return denied.Wait(1)
	}

	if out.err != nil || !out.healthy {
		// a stream that opens and ends flips the state back and forth: one warning for the outage
		if store.state.set(WatchRetrying, WatchReasonUnavailable) && !w.warned {
			w.warned = true

			w.log.LogAttrs(ctx, slog.LevelWarn,
				"the MongoDB watch is not available: changes are found by the polling until it is back",
				store.where()...)
		}
	}

	if !out.healthy {
		// a stream that ended before it lived (with an error or without) is a failure, so a server that closes every
		// stream at once is not asked in a loop
		w.failures++

		if w.failures >= watchResetAfter {
			w.token = nil // a token that never works: start again from the current state
		}
	}

	backoff := poller.Backoff{Base: watchBase, Max: watchMaxPause, Floor: watchFloor, Rand: store.rand}

	return backoff.Wait(max(w.failures, 1))
}

// warnNotWatching is the one warning of a watch that the server cannot serve or refuses.
func (w *watcher) warnNotWatching(ctx context.Context, out outcome) {
	attrs := append(w.store.where(), slog.String("reason", out.reason))

	if out.state == WatchNotAvailable {
		w.log.LogAttrs(ctx, slog.LevelWarn,
			"the MongoDB watch is not available (a change stream needs a replica set): "+
				"changes are found by the polling alone", attrs...)

		return
	}

	w.log.LogAttrs(ctx, slog.LevelWarn,
		"the MongoDB watch is refused: changes are found by the polling alone; "+
			"the user needs changeStream on the database", attrs...)
}

// where names the database in a log line.
func (s *Store) where() []slog.Attr {
	return []slog.Attr{slog.String("database", s.name)}
}
