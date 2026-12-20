package configsync

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// Wait is the longest a request waits for the flag source check that its flagConfigEtag or
	// flagConfigLastModified asks for. The request context ends the wait earlier.
	Wait = 2 * time.Second
	// MinInterval is the shortest time between two flag source checks that requests start: a client that names a
	// configuration that never comes (a made-up value) costs the flag sources one check per interval, for the
	// whole relay, however many requests it sends. A request that arrives while a check runs waits for that check.
	MinInterval = time.Second

	// QueryETag is the query parameter of the OFREP bulk evaluation that carries the etag of the change notification.
	QueryETag = "flagConfigEtag"
	// QueryLastModified is the query parameter that carries the lastModified of the change notification.
	QueryLastModified = "flagConfigLastModified"
)

// Target is the configuration a request names. The zero value names none.
type Target struct {
	etag string
	// modified is the unix time in seconds of flagConfigLastModified, valid when hasModified is set.
	modified    int64
	hasModified bool
}

// FromRequest reads the parameters of the request. It allocates nothing when the request carries neither of them
// (the common case): the raw query is searched before it is parsed. A value that cannot be read is as if it was not
// sent, a request is never refused for it.
func FromRequest(r *http.Request) (Target, bool) {
	raw := r.URL.RawQuery
	if raw == "" || !strings.Contains(raw, "flagConfig") {
		return Target{}, false
	}

	query := r.URL.Query()
	target := Target{etag: query.Get(QueryETag)}

	target.modified, target.hasModified = parseLastModified(query.Get(QueryLastModified))

	return target, target.etag != "" || target.hasModified
}

// parseLastModified reads unix seconds or an ISO 8601 date-time; anything else is as if it was not sent.
func parseLastModified(value string) (int64, bool) {
	if value == "" {
		return 0, false
	}

	secs, err := strconv.ParseInt(value, 10, 64)
	if err == nil {
		return secs, secs >= 0
	}

	when, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return 0, false
	}

	return when.Unix(), true
}

// Behind reports whether the flag set serves another configuration than the one named. The ETag decides when it is
// sent; otherwise the configuration is behind when it was built before the named date (whole seconds).
func (t Target) Behind(set service.ConfigVersioned) bool {
	if t.etag != "" {
		return t.etag != set.ConfigETag()
	}

	// a configuration with no date (a generation without createdAt) cannot be compared: the etag decides
	date := set.ConfigModified()

	return t.hasModified && !date.IsZero() && t.modified > date.Unix()
}

// Gate starts the flag source checks that requests ask for. A request that is behind is answered only after a check
// that started after it arrived (or when its wait ends), so it never takes the state it found as the answer to a
// notification. The checks are at least [MinInterval] apart: a request that finds no slot free waits for the next
// one, and the requests that arrive before that check starts share it.
//
// The checks run in the goroutines of [Gate.Run], which the server starts with its own run context: a check never
// runs on the context of a request, so nothing of the request (its values, its logger, its cancellation) is reachable
// from it, and it ends when the server stops. Once a round is claimed its check runs whatever happens to the request
// that claimed it: the claim queues the check, and Run starts it. A gate whose Run has stopped answers every request
// with false at once; one whose Run has not started yet keeps the check queued for it.
type Gate struct {
	now func() time.Time
	// after is the timer of a slot, see [NewGateWith].
	after func(time.Duration) <-chan time.Time
	log   *slog.Logger
	// wake tells Run that the queue has a check (a buffer of one: a signal is never lost).
	wake chan struct{}
	// stopped is closed when Run returns.
	stopped chan struct{}
	next    *round
	tracing tracing.Providers
	last    time.Time
	// queue holds the claimed rounds that Run has not started yet, under mu.
	queue []job
	// interval is the shortest time between two checks, [MinInterval] unless [Gate.WithMinInterval] changed it.
	interval time.Duration
	mu       sync.Mutex
	state    runState
	started  bool
}

// runState is where the gate is in its life: not run yet, running, stopped.
type runState int

const (
	stateIdle runState = iota
	stateRunning
	stateStopped
)

// ErrRunTwice is returned by [Gate.Run] when the gate was run before: a gate runs once.
var ErrRunTwice = errors.New("the flag sources gate was already run")

// job is a claimed round, with what its check needs.
type job struct {
	refresher service.Refresher
	rnd       *round
	causes    []trace.Link
}

// maxCauseLinks is how many requests the span of a check links to.
const maxCauseLinks = 8

// round is one check that waits for its slot, or runs.
type round struct {
	at   time.Time
	done chan struct{}
	// ok is set before done closes: the check finished within its bound.
	// causes are the span contexts of the requests that joined the round, for the links of its span.
	causes  []trace.Link
	ok      bool
	claimed bool
}

// NewGate returns a gate on the clock of the process and on real timers.
func NewGate() *Gate { return NewGateWith(clock.Mono, time.After) }

// NewGateWith returns a gate that reads the time from now and waits for a slot with after (a timer that fires once
// after the duration): tests give it a clock and timers they drive.
func NewGateWith(now func() time.Time, after func(time.Duration) <-chan time.Time) *Gate {
	return &Gate{
		now:      now,
		interval: MinInterval,
		after:    after,
		wake:     make(chan struct{}, 1),
		stopped:  make(chan struct{}),
	}
}

// Run runs the checks that requests claim, until ctx is done, and returns when the checks in flight have returned. The
// checks derive from ctx (the run context of the server): they end when it ends, whatever the requests that asked for
// them did. It returns [ErrRunTwice] (and does nothing) for a gate that was run before.
func (g *Gate) Run(ctx context.Context) error {
	g.mu.Lock()

	if g.state != stateIdle {
		g.mu.Unlock()

		return ErrRunTwice
	}

	g.state = stateRunning

	// a check claimed before Run started waits in the queue: its interval starts with the state change, in the same
	// step, so a request that joins right after cannot claim a slot that is free again
	if len(g.queue) > 0 {
		g.last, g.started = g.now(), true
	}

	g.mu.Unlock()

	var checks sync.WaitGroup

	defer func() {
		g.mu.Lock()
		g.state = stateStopped
		left := g.queue
		g.queue = nil
		g.mu.Unlock()

		// the requests that still wait are told first (a check that never started is a check that did not finish),
		// then the checks in flight are waited for
		for i := range left {
			close(left[i].rnd.done)
		}

		close(g.stopped)
		checks.Wait()
	}()

	for {
		for _, next := range g.takeQueue() {
			checks.Go(func() { g.check(ctx, next) })
		}

		select {
		case <-g.wake:
		case <-ctx.Done():
			return nil
		}
	}
}

// WithMinInterval sets the shortest time between two checks (server.configSync.minInterval); zero or less keeps
// [MinInterval]. It returns the gate, and is called before the gate runs.
func (g *Gate) WithMinInterval(interval time.Duration) *Gate {
	if interval > 0 {
		g.interval = interval
	}

	return g
}

// WithTelemetry gives the gate the service logger and the tracing providers: the checks it starts run apart from the
// requests that asked for them, with the logger of the component (component=configsync) and a span of their own. It
// returns the gate.
func (g *Gate) WithTelemetry(logger *slog.Logger, providers tracing.Providers) *Gate {
	g.log, g.tracing = logger, providers

	return g
}

// CheckNow asks the flag sources for the latest configuration for a request that is behind, and waits for the
// answer: for the slot of its check (at most one check starts per [MinInterval]) and for the check itself, in all at
// most [Wait] and never longer than ctx. It reports whether a check that started after the request arrived finished;
// false means the wait ended first, and the caller answers with what the relay has.
func (g *Gate) CheckNow(ctx context.Context, refresher service.Refresher) bool {
	select {
	case <-g.stopped:
		return false
	default:
	}

	ctx, cancel := context.WithTimeout(ctx, Wait)
	defer cancel()

	rnd, delay := g.join()
	g.cause(ctx, rnd)

	if delay > 0 {
		select {
		case <-g.after(delay):
		case <-rnd.done:
			return rnd.ok
		case <-g.stopped:
			return false
		case <-ctx.Done():
			return false
		}
	}

	// the check is shared with every request that joined the round: the claim hands it to [Gate.Run] in one step, so
	// it runs whatever becomes of this request, on the context of the server, bounded by [Wait] from its start. It
	// keeps nothing of the request (its values, its logger with the request id, its span, its baggage): the requests
	// are links of the span of the check. This request then only waits, like the others.
	g.claim(rnd, refresher)

	select {
	case <-rnd.done:
		return rnd.ok
	case <-g.stopped:
		return false
	case <-ctx.Done():
		return false
	}
}

// takeQueue returns the claimed rounds that wait for Run, and starts the interval of the next check when there are.
func (g *Gate) takeQueue() []job {
	g.mu.Lock()
	defer g.mu.Unlock()

	queued := g.queue
	g.queue = nil

	if len(queued) > 0 {
		g.last, g.started = g.now(), true
	}

	return queued
}

// cause remembers the span of a request that joined the round, as a link of the check, unless the check started.
func (g *Gate) cause(ctx context.Context, rnd *round) {
	spanCtx := trace.SpanContextFromContext(ctx)
	if !spanCtx.IsValid() {
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if !rnd.claimed && len(rnd.causes) < maxCauseLinks {
		rnd.causes = append(rnd.causes, trace.Link{SpanContext: spanCtx})
	}
}

// check is the check of a round: it ends the wait of every request that joined it. Its logger is the one of the
// component, its span a root that links the requests, and its bound is [Wait].
func (g *Gate) check(ctx context.Context, next job) {
	// ctx is the run context of the server: it holds no value of a request
	ctx, cancel := context.WithTimeout(logctx.With(ctx, g.logger()), Wait)
	defer cancel()

	spanName, spanOpts := tracing.Background(tracing.ComponentConfigSync, "check", trace.WithLinks(next.causes...))
	ctx, span := g.tracing.Tracer().Start(ctx, spanName, spanOpts...)

	rnd := next.rnd

	// a panic of the refresher is a failed check: the requests that wait are told, and answer with what the relay has
	var err error

	panicErr := panicguard.Call(ctx, "flag source check", func() { _, err = next.refresher.Refresh(ctx) })
	if panicErr != nil {
		err = panicErr
	}

	rnd.ok = err == nil

	if err != nil {
		span.SetStatus(codes.Error, "check failed")
	}

	// the span ends before the requests are told: a request that returns finds it ended
	span.End()

	close(rnd.done)
}

// logger is the logger of the checks: the child of the component, or the logger that discards.
func (g *Gate) logger() *slog.Logger {
	return logctx.Component(nilguard.LoggerOrDiscard(g.log), tracing.ComponentConfigSync)
}

// join returns the check the request waits for, and how long until its slot. A check that has not started yet is
// shared: it starts after every request that joins it arrived.
func (g *Gate) join() (*round, time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.now()

	if g.state == stateIdle && len(g.queue) > 0 {
		// Coalesce concurrent callers arriving before Run starts onto the single queued check.
		return g.queue[0].rnd, 0
	}

	if g.next != nil {
		return g.next, max(g.next.at.Sub(now), 0)
	}

	slot := now
	if g.started && g.last.Add(g.interval).After(now) {
		slot = g.last.Add(g.interval)
	}

	g.next = &round{at: slot, done: make(chan struct{})}

	return g.next, slot.Sub(now)
}

// claim queues the check of the round, unless another request did: it is one step under the mutex, so a request that
// leaves right after cannot take the check with it. A running gate starts the interval of the next check now; a gate
// that has stopped answers the round at once, and one that has not started keeps the check for its Run.
func (g *Gate) claim(rnd *round, refresher service.Refresher) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if rnd.claimed {
		return
	}

	rnd.claimed = true

	if g.next == rnd {
		g.next = nil
	}

	switch g.state {
	case stateStopped:
		close(rnd.done)
	case stateRunning:
		g.last, g.started = g.now(), true

		fallthrough
	case stateIdle:
		if g.state == stateIdle && len(g.queue) > 0 {
			return
		}

		g.queue = append(g.queue, job{refresher: refresher, rnd: rnd, causes: slices.Clone(rnd.causes)})

		select {
		case g.wake <- struct{}{}:
		default:
		}
	}
}
