package configsync

import (
	"context"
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
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// Wait is the longest a request waits for the control plane check that its flagConfigEtag or
	// flagConfigLastModified asks for. The request context ends the wait earlier.
	Wait = 2 * time.Second
	// MinInterval is the shortest time between two control plane checks that requests start: a client that names a
	// configuration that never comes (a made-up value) costs the control plane one check per interval, for the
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

// Gate starts the control plane checks that requests ask for. A request that is behind is answered only after a check
// that started after it arrived (or when its wait ends), so it never takes the state it found as the answer to a
// notification. The checks are at least [MinInterval] apart: a request that finds no slot free waits for the next
// one, and the requests that arrive before that check starts share it.
type Gate struct {
	last    time.Time
	next    *round
	now     func() time.Time
	after   func(time.Duration) <-chan time.Time
	log     *slog.Logger
	tracing tracing.Providers
	mu      sync.Mutex
	started bool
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
func NewGate() *Gate { return NewGateWith(clock.Now, time.After) }

// NewGateWith returns a gate that reads the time from now and waits for a slot with after (a timer that fires once
// after the duration): tests give it a clock and timers they drive.
func NewGateWith(now func() time.Time, after func(time.Duration) <-chan time.Time) *Gate {
	return &Gate{now: now, after: after}
}

// WithTelemetry gives the gate the service logger and the tracing providers: the checks it starts run apart from the
// requests that asked for them, with the logger of the component (component=configsync) and a span of their own. It
// returns the gate.
func (g *Gate) WithTelemetry(logger *slog.Logger, providers tracing.Providers) *Gate {
	g.log, g.tracing = logger, providers

	return g
}

// CheckNow asks the control plane for the latest configuration for a request that is behind, and waits for the
// answer: for the slot of its check (at most one check starts per [MinInterval]) and for the check itself, in all at
// most [Wait] and never longer than ctx. It reports whether a check that started after the request arrived finished;
// false means the wait ended first, and the caller answers with what the relay has.
func (g *Gate) CheckNow(ctx context.Context, refresher service.Refresher) bool {
	ctx, cancel := context.WithTimeout(ctx, Wait)
	defer cancel()

	rnd, delay := g.join()
	g.cause(ctx, rnd)

	if delay > 0 {
		select {
		case <-g.after(delay):
		case <-rnd.done:
			return rnd.ok
		case <-ctx.Done():
			return false
		}
	}

	if g.claim(rnd) {
		// the check runs in the poll loop of the relay and is shared with every request that joined the round: it is
		// bounded by [Wait] from its start, not by the context of the request that started it, so the end of that
		// request's wait does not end the wait of the others. It keeps nothing of the request (its logger with the
		// request id, its span, its baggage): the requests are links of the span of the check.
		go g.run(context.WithoutCancel(ctx), refresher, rnd, g.takeCauses(rnd))
	}

	select {
	case <-rnd.done:
		return rnd.ok
	case <-ctx.Done():
		return false
	}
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

// takeCauses returns the requests that joined the round.
func (g *Gate) takeCauses(rnd *round) []trace.Link {
	g.mu.Lock()
	defer g.mu.Unlock()

	return slices.Clone(rnd.causes)
}

// run is the check of a round: it ends the wait of every request that joined it. Its logger is the one of the
// component, its span a root that links the requests, and its bound is [Wait].
func (g *Gate) run(ctx context.Context, refresher service.Refresher, rnd *round, causes []trace.Link) {
	// what is left of the request in the context is its values other than the logger and the span, which are
	// replaced here (the baggage, which is for tracing only): the deadline and the cancellation are dropped
	ctx, cancel := context.WithTimeout(logctx.With(ctx, g.logger()), Wait)
	defer cancel()

	ctx, span := g.tracing.Background(ctx, tracing.ComponentConfigSync, "check", trace.WithLinks(causes...))

	_, err := refresher.Refresh(ctx)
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

	if g.next != nil {
		return g.next, max(g.next.at.Sub(now), 0)
	}

	slot := now
	if g.started && g.last.Add(MinInterval).After(now) {
		slot = g.last.Add(MinInterval)
	}

	g.next = &round{at: slot, done: make(chan struct{})}

	return g.next, slot.Sub(now)
}

// claim makes the caller the one that runs the round, and starts the interval of the next one.
func (g *Gate) claim(rnd *round) bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	if rnd.claimed {
		return false
	}

	rnd.claimed = true

	if g.next == rnd {
		g.next = nil
	}

	g.last, g.started = g.now(), true

	return true
}
