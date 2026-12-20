package kvusage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// rounds is the number of times a flag set whose write may pass is sent in one flush: the first time and one repeat.
const rounds = 2

// errDialAborted is what the flushes that wait for a dial get when the dial ended without a result (a panic).
var errDialAborted = errors.New("the dial did not finish")

// clientConn is the client of the engine; every call that goes to the store is counted as one round trip.
type clientConn struct {
	Client

	announcer Announcer // the client as an Announcer, nil when it was dialled with Dial
	trips     *atomic.Int64
	// sequential is set for a client that sends the transactions of one call one after the other: each is a trip.
	sequential bool
}

// Engine executes transactional KV usage flushes with partial-failure memory, bounded retry drops, and delivery
// markers to resolve lost EXEC answers.
type Engine struct {
	client        *clientConn
	dialing       *dialCall
	written       map[*exporter.UsageEvent]struct{}
	slow          map[string]struct{}
	fails         map[string]failRun
	openBatch     map[*exporter.UsageEvent]struct{}
	markers       map[string][]attempt
	markerRetryAt time.Time
	errPrefix     string
	droppedCode   string
	instance      string
	dropped       atomic.Int64
	roundTrips    atomic.Int64
	remembered    atomic.Int64
	mu            sync.Mutex
	closed        bool
	capped        bool
	noTx          bool
	droppedCounts bool
	markerRefused atomic.Bool
	announce      atomic.Bool
	readOnly      atomic.Bool
	suspect       atomic.Bool // ROLE said replica: the first write decides, see startupRole
	setRefused    bool
	getRefused    bool
	checkRole     bool // a client was just dialled: the first flush on it asks the store for its role
	overFlushes   int
	markerSeq     uint64
}

// dialCall is the one dial in flight: the callers that come meanwhile wait on done.
type dialCall struct {
	err  error
	done chan struct{}
}

type flushState struct {
	sent        map[string]struct{}
	outage      error
	bySet       map[string][]exporter.ExportableEvent
	batch       usagefold.Batch
	lost        lossTally
	unconfirmed unconfirmedTally
	stopped     bool
	trial       bool
}

type unconfirmedTally struct {
	sets    int
	records int
	counts  int64
}

func (c *clientConn) Probe(ctx context.Context) error {
	c.trips.Add(1)

	err := c.Client.Probe(ctx)
	if err != nil {
		return fmt.Errorf("probe: %w", err)
	}

	return nil
}

func (c *clientConn) Replica(ctx context.Context) (bool, error) {
	c.trips.Add(1)

	replica, err := c.Client.Replica(ctx)
	if err != nil {
		return false, fmt.Errorf("role: %w", err)
	}

	return replica, nil
}

func (c *clientConn) Get(ctx context.Context, key string) (string, bool, error) {
	c.trips.Add(1)

	value, found, err := c.Client.Get(ctx, key)
	if err != nil {
		return "", false, fmt.Errorf("get: %w", err)
	}

	return value, found, nil
}

func (c *clientConn) Exec(ctx context.Context, txs [][]Op) []TxResult {
	if c.sequential {
		c.trips.Add(int64(len(txs)))
	} else {
		c.trips.Add(1)
	}

	return c.Client.Exec(ctx, txs)
}

// New creates a transactional KV usage flush engine.
func New() *Engine {
	return &Engine{}
}

// Dropped returns the sum of increments lost for good due to permanent refusals or retry limits.
func (e *Engine) Dropped() int64 { return e.dropped.Load() }

// RoundTrips returns the number of round trips that the engine made to the store since it was built: the probe of the
// transaction, the reads of delivery markers and the transactions of the flag sets: up to eight transactions of one
// flag set share a trip, or one trip each for a client that sends them one by one ([Config.SequentialExec]). It does
// not grow with the number of flags of a flush, only with the number of transactions.
func (e *Engine) RoundTrips() int64 { return e.roundTrips.Load() }

// MarkerRefused reports whether the store currently refuses delivery marker commands (SET/GET).
func (e *Engine) MarkerRefused() bool { return e.markerRefused.Load() }

// ReadOnly reports whether the store answered the last write with READONLY: the connection points at a replica (on a
// Global Datastore, a cluster of a secondary region). While it is true each flush sends one transaction of one flag
// set (the smallest write the flush makes anyway) and stops at once if the store still refuses; the state ends with the
// first write that the store accepts.
func (e *Engine) ReadOnly() bool { return e.readOnly.Load() }

// Remembered returns the number of usage records currently remembered as written after a failed flush.
func (e *Engine) Remembered() int { return int(e.remembered.Load()) }

// Close closes the underlying client if opened and marks the engine closed.
func (e *Engine) Close() error {
	e.mu.Lock()
	client := e.client
	prefix := e.errPrefix
	e.client = nil
	e.closed = true
	e.mu.Unlock()

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("%s: close: %w", prefix, err)
	}

	return nil
}

// Export writes events in one transaction per flag set.
func (e *Engine) Export(ctx context.Context, cfg *Config, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		// nothing is queued, so nothing is pending a resend
		e.forget(ctx)

		return nil
	}

	keys, err := layout.New(cfg.KeyPrefix)
	if err != nil {
		return fmt.Errorf("%s: %w", cfg.ErrorPrefix, err)
	}

	if e.newBatch(events) {
		// the batch that the memory belongs to never came back (the manager ended it without a call): start clean
		e.forget(ctx)
	}

	e.forgetEvicted(events)

	events = e.unwritten(events)
	if len(events) == 0 {
		// a resend of which every record was written by the flush that failed
		e.forget(ctx)

		return nil
	}

	now := clockNow(cfg.Now)

	batch, err := usagefold.Fold(events, foldOptions(cfg, now))
	if err != nil {
		return fmt.Errorf("%s: %w", cfg.ErrorPrefix, err)
	}

	if len(batch.Sets) == 0 {
		// the batch has nothing to write: the manager consumes it
		e.forget(ctx)

		return nil
	}

	done, sent, err := e.flush(ctx, cfg, keys, events, batch, now)
	if err != nil {
		return e.failed(ctx, cfg, events, flushed{done: done, sent: sent}, now, err)
	}

	e.forget(ctx)

	return nil
}

func foldOptions(cfg *Config, now time.Time) usagefold.Options {
	return usagefold.Options{
		HourlyRetention:   cfg.HourlyRetention,
		DailyRetention:    cfg.DailyRetention,
		LastUsedRetention: cfg.LastUsedRetention,
		Now:               func() time.Time { return now },
	}
}

func clockNow(now func() time.Time) time.Time {
	if now != nil {
		return now()
	}

	return clock.Now()
}

func flushTimeout(cfg *Config) time.Duration {
	if cfg.Timeout <= 0 {
		return cloudtimeout.Default
	}

	return cfg.Timeout
}

func maxRemembered(cfg *Config) int {
	if cfg.MaxRemembered <= 0 {
		return DefaultMaxRemembered
	}

	return cfg.MaxRemembered
}

// open returns the client, made when there is none. The lock is held to read and to set the client, never while the
// dial runs: a slow server must not hold [Engine.Close]. One dial is in flight at a time: the other flushes wait for
// its result (or for their context), so no second connection is opened. When Close came during the dial, the client
// made is closed and never stored.
func (e *Engine) open(ctx context.Context, cfg *Config) (*clientConn, error) {
	for {
		e.mu.Lock()

		if e.closed {
			e.mu.Unlock()

			return nil, cfg.ErrClosed
		}

		if e.client != nil {
			client := e.client
			e.mu.Unlock()

			return client, nil
		}

		call := e.dialing
		owner := call == nil

		if owner {
			call = &dialCall{done: make(chan struct{})}
			e.dialing = call
		}

		e.mu.Unlock()

		if owner {
			return e.dialOne(call, cfg)
		}

		select {
		case <-call.done:
		case <-ctx.Done():
			return nil, fmt.Errorf("%s: connect: %w", cfg.ErrorPrefix, context.Cause(ctx))
		}

		if call.err != nil {
			return nil, call.err
		}
	}
}

// dialOne dials as the one dialer, then wakes the flushes that wait for the dial.
func (e *Engine) dialOne(call *dialCall, cfg *Config) (*clientConn, error) {
	var (
		client    Client
		announcer Announcer
		err       error
	)

	// The reservation is settled on every exit of the dial: when the dial panics, the panic goes on, and the flushes
	// that wait get an error, so the next flush dials again.
	completed := false

	defer func() {
		if completed {
			return
		}

		e.mu.Lock()
		e.dialing = nil
		call.err = fmt.Errorf("%s: connect: %w", cfg.ErrorPrefix, errDialAborted)
		e.mu.Unlock()
		close(call.done)
	}()

	if cfg.DialAnnouncer != nil {
		announcer, err = cfg.DialAnnouncer()
		client = announcer
	} else {
		client, err = cfg.Dial()
	}

	completed = true

	var wrapped *clientConn
	if err == nil {
		wrapped = &clientConn{
			Client: client, announcer: announcer, trips: &e.roundTrips, sequential: cfg.SequentialExec,
		}
	}

	e.mu.Lock()
	e.dialing = nil

	closed := e.closed

	switch {
	case err != nil:
		call.err = fmt.Errorf("%s: connect: %w", cfg.ErrorPrefix, err)
	case !closed:
		e.errPrefix = cfg.ErrorPrefix
		e.client = wrapped
		e.checkRole = true
		e.announce.Store(cfg.Announce != nil && announcer != nil)
	}

	e.mu.Unlock()
	close(call.done)

	switch {
	case call.err != nil:
		return nil, call.err
	case closed:
		errlog.Warn(context.Background(), "Close", client.Close())

		return nil, cfg.ErrClosed
	}

	return wrapped, nil
}

func (e *Engine) flush(
	ctx context.Context, cfg *Config, keys layout.Layout, events []exporter.ExportableEvent, batch usagefold.Batch,
	now time.Time,
) (map[string]struct{}, map[string]struct{}, error) {
	client, err := e.open(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, flushTimeout(cfg))
	defer cancel()

	err = e.prepare(ctx, cfg, client)
	if err != nil {
		return nil, nil, err
	}

	e.announceOnce(ctx, cfg, client.announcer)

	var (
		state   = newFlushState(events, batch)
		first   error
		pending = e.sendOrder(batch.SetNames())
	)

	state.trial = e.readOnly.Load() || e.suspect.Load()

	for round := 0; round < rounds && len(pending) > 0 && !state.stopped; round++ {
		var failed error

		pending, failed = e.round(ctx, cfg, client, keys, pending, now, &state)
		first = cmp.Or(first, failed)
	}

	e.noteDropped(ctx, state.lost)
	e.noteUnconfirmed(ctx, state.unconfirmed)

	done := make(map[string]struct{}, len(batch.Sets))
	for name := range batch.Sets {
		done[name] = struct{}{}
	}

	for _, name := range pending {
		delete(done, name)
	}

	e.settleSlow(done)
	e.settleMarkers(done)

	switch {
	case len(pending) > 0 && state.stopped:
		return done, state.sent, fmt.Errorf(
			"%w: %w, %d of %d flag sets not written: %w", cfg.ErrBatch, exporter.ErrReadOnly, len(pending),
			len(batch.Sets), first)
	case len(pending) > 0:
		return done, state.sent, fmt.Errorf(
			"%w: %d of %d flag sets not written: %w", cfg.ErrBatch, len(pending), len(batch.Sets), first)
	case state.outage != nil:
		return done, state.sent, fmt.Errorf("%w: the server refused MULTI: %w", cfg.ErrBatch, state.outage)
	}

	return done, state.sent, nil
}

// prepare reads the role of a new connection and probes the store. A read-only or suspected store is asked with the
// first transaction itself: a probe would only add a round trip.
func (e *Engine) prepare(ctx context.Context, cfg *Config, client Client) error {
	e.startupRole(ctx, client)

	if e.readOnly.Load() || e.suspect.Load() {
		return nil
	}

	return e.probe(ctx, cfg, client)
}

// announceOnce sends the announcement of a new connection (see [Config.Announce]). A failure is logged once for the
// connection and never fails the flush. It is not counted in [Engine.RoundTrips]: it is one command at the start of a
// connection, not part of a flush.
func (e *Engine) announceOnce(ctx context.Context, cfg *Config, client Announcer) {
	if !e.announce.CompareAndSwap(true, false) {
		return
	}

	err := cfg.Announce(ctx, client)
	if err != nil {
		logctx.Component(logctx.From(ctx), "exporter").LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter cannot write its retentions note: readers use their own defaults",
			slogkit.Err(err))
	}
}

func (e *Engine) probe(ctx context.Context, cfg *Config, client Client) error {
	err := client.Probe(ctx)
	e.noteTransactions(ctx, err)

	if err == nil {
		return nil
	}

	cause := replyOnly(cfg, err)

	if code, ok := replyCodeOf(err); ok && code == codeNoPerm {
		return fmt.Errorf("%w: %w: %w", cfg.ErrBatch, cfg.ErrTransactionsRefused, cause)
	}

	return fmt.Errorf("%w: %w", cfg.ErrBatch, cause)
}

func (e *Engine) noteTransactions(ctx context.Context, err error) {
	refused := err != nil

	e.mu.Lock()
	changed := refused != e.noTx
	e.noTx = refused
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if refused {
		code, _ := replyCodeOf(err)
		logger.LogAttrs(ctx, slog.LevelWarn, "the usage exporter cannot start a transaction: nothing is sent",
			slog.String("code", code))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter can start a transaction again")
}

func (e *Engine) round(
	ctx context.Context, cfg *Config, client Client, keys layout.Layout, pending []string, now time.Time,
	state *flushState,
) ([]string, error) {
	var (
		retry []string
		first error
	)

	// one pipeline for each flag set: on a cluster the commands of one call must share a slot, and a transaction's keys
	// do (the hash tag of the flag set)
	for i, name := range pending {
		if state.stopped {
			// the store refused with READONLY: nothing more is sent in this flush
			retry = append(retry, pending[i:]...)

			break
		}

		again, failure := e.sendSet(ctx, cfg, client, keys, name, now, state)
		if again {
			retry = append(retry, name)

			// the first failure of the round is kept
			if first == nil {
				first = failure
			}
		}
	}

	return retry, first
}

func (e *Engine) sendSet(
	ctx context.Context, cfg *Config, client Client, keys layout.Layout, name string, now time.Time,
	state *flushState,
) (bool, error) {
	stop, err := e.settleEarlier(ctx, cfg, client, name, now, state)
	if stop {
		return err != nil, err
	}

	set, carried, err := e.owed(cfg, state, name, now)
	if err != nil {
		return true, err
	}

	if set == nil {
		// every record of the set is written
		return false, nil
	}

	chunks := chunksOf(set, carried)
	snd := &sender{eng: e, cfg: cfg, client: client, state: state, keys: keys, name: name, now: now}

	return e.transmit(ctx, snd, chunks)
}

func (e *Engine) settleEarlier(
	ctx context.Context, cfg *Config, client Client, name string, now time.Time, state *flushState,
) (bool, error) {
	live := ctx.Err() == nil

	for {
		prior, open := e.nextAttempt(name)
		if !open {
			return false, nil
		}

		delivered, unknown, err := e.resolve(ctx, cfg, client, name, prior, now)
		if err != nil {
			if live {
				state.sent[name] = struct{}{}

				if ctx.Err() != nil {
					e.markSlow(name)
				}
			}

			return true, err
		}

		switch {
		case delivered:
			e.settleDelivered(prior)
		case unknown:
			// not sent again: a double count is worse than an honest, counted loss
			e.settleDelivered(prior)
			e.dropped.Add(prior.counts())

			state.unconfirmed.sets++
			state.unconfirmed.records += len(prior.records)
			state.unconfirmed.counts += prior.counts()
		}
	}
}

func (e *Engine) owed(
	cfg *Config, state *flushState, name string, now time.Time,
) (*usagefold.Set, []exporter.ExportableEvent, error) {
	all := state.bySet[name]
	records := e.unwritten(all)

	switch {
	case len(records) == 0:
		return nil, nil, nil
	case len(records) == len(all):
		return state.batch.Sets[name], records, nil
	}

	set, err := refold(cfg, name, records, now)

	return set, records, err
}

func refold(
	cfg *Config, name string, records []exporter.ExportableEvent, now time.Time,
) (*usagefold.Set, error) {
	batch, err := usagefold.Fold(records, foldOptions(cfg, now))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cfg.ErrorPrefix, err)
	}

	return batch.Sets[name], nil
}

func newFlushState(events []exporter.ExportableEvent, batch usagefold.Batch) flushState {
	state := flushState{sent: map[string]struct{}{}, batch: batch, bySet: map[string][]exporter.ExportableEvent{}}

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			state.bySet[rec.FlagSet] = append(state.bySet[rec.FlagSet], event)
		}
	}

	return state
}

// IsContextErr reports whether err is cancellation or deadline exceeded, useful for tests or adapters.
func IsContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
