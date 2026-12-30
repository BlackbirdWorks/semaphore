package polling

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// The span of a pass, and its attributes. The attributes name places that the operator configured (a connection of
// the bootstrap file, the prefix or the key of a flag set file, which is configuration) and counts: no content, no key
// of an object that the pass found, and never a query string.
const (
	passOperation    = "poll"
	attrConnections  = "semaphore.flagsource.connections"
	attrPrefixes     = "semaphore.flagsource.prefixes"
	attrListed       = "semaphore.flagsource.listed"
	attrChanged      = "semaphore.flagsource.changed"
	attrIncomplete   = "semaphore.flagsource.incomplete"
	attrResult       = "semaphore.flagsource.result"
	resultOK         = "ok"
	resultIncomplete = "incomplete"
	resultFailed     = "failed"
	// resultCancelled is a pass that ended because its context did (the relay stops): it is not an error.
	resultCancelled = "cancelled"
)

// maxCauseLinks is how many requests a pass links to: the first ones that asked for it since the last pass started.
const maxCauseLinks = 8

// resultsKept is how many finished passes a lane remembers the result of.
const resultsKept = 64

// nudgeFloor is the shortest time between two passes that a nudge starts in a lane that waits after a failed pass: a
// stream of events cannot defeat the backoff of a store that fails. It doubles with each pass in a row that a nudge
// started and that failed, up to the backoff cap of the lane, and goes back to this value when a pass works.
const nudgeFloor = time.Second

// lane is the passes of one place to look at: a source of the sources, the flag set of the bootstrap file, or (for
// [Source.Poll]) all of them together. A lane runs one pass at a time, so a read that hangs is one attempt, never a
// pile
// of them, and it holds nothing but its own place: the state of a pass (what was read, what was sent, what was missing)
// belongs to the lane.
type lane struct {
	*Source

	// askedAt is when a call of [Source.RefreshFiles] last asked this lane for a pass, and askedNeed the number of the
	// pass that answers it; both under the lock of the source.
	askedAt      time.Time
	errAt        time.Time
	runningSince time.Time
	// askedUntil is the end of the asked wait that runs, zero when none does; under the lock of the source.
	askedUntil time.Time
	// latestAsked is the latest end of a wait that an answer asked for since the last asked wait ended: an answer that
	// arrives while a wait runs can ask for a later end than askedUntil. Under the lock of the source.
	latestAsked time.Time
	lastErr     error
	// causes are the span contexts of the requests that asked for the next pass (a refresh): the pass links to them, it
	// is never their child. At most [maxCauseLinks].
	causes []trace.Link
	slot   chan struct{} // taken by the pass that runs: one pass at a time
	// perKeyFolders are the folders (connection and folder) whose wanted keys were not all in the pages of their listing,
	// with the pass that found it: they are asked for one by one while a flag set file names a key in them, and listed
	// again after perKeyRetryPasses passes. Nothing is shared.
	perKeyFolders map[string]uint64
	partial       map[string]*partialList
	// validated are the objects that a read of the open round read or revalidated: the round does not ask for them again.
	validated map[string]struct{}
	// roundAll and roundSpecs are the places the open round was started for.
	roundAll, roundSpecs []SourceSpec
	// nudge asks for a pass now; endCh is closed when a pass ends; retired is closed when the lane is stopped for good
	// (its place is not looked at any more).
	nudge   chan struct{}
	endCh   chan struct{}
	retired chan struct{}
	// askedWake is the wake of a wait that a store asked for: nothing sends on it, so no nudge ends that wait. It is a
	// channel of the lane, so a [Config.Scheduler] still tells the lanes apart by their wake.
	askedWake chan struct{}
	// halted is closed when the [Source.Run] that made the lane stops: no pass starts after it.
	halted chan struct{}
	// results are the errors of the last passes by number: the answer of a [Source.Refresh] is the result of the pass
	// that answers it, not of a later one.
	results map[uint64]error
	// misses are the flag files that were missing, and when they are asked for again.
	misses map[string]miss
	cache  map[string]*entry
	// floors are the dates of the newest bytes that the lane applied for each object, kept while a read of the object is
	// refused as older (see [staleRead]): an entry that is a problem leaves the cache, the date does not.
	floors map[string]time.Time
	// panicked are the objects whose last read panicked, with the type of the panic value: the stack is logged when an
	// object enters this set or changes its type, and the read that works again leaves it.
	panicked map[string]string
	// reading are the objects with a read that runs, an abandoned one included; slowSeen are the objects whose read
	// reached its bound in the pass, slowBack the ones that answered after they had; slowLogged the ones reported.
	reading map[string]struct{}
	// late are the good answers of slow reads (reads the pass stopped waiting for) that arrived after their pass: the
	// next pass applies them, with no new request. life is the end of the context the passes of the lane run within.
	late map[string]lateEntry
	// waiting are the objects that need a request and have none running, with the pass since which each one waits: a pass
	// starts its reads in that order (see [lane.readOrder]). It holds only objects the last pass listed.
	waiting map[string]waitMark
	life    <-chan struct{}
	// readers are the reader slots of the lane, [config.Concurrency] of them: a read holds one from its start until its
	// goroutine ends, so the requests of a lane never exceed what main made.
	readers chan struct{}
	// touched are the connections of the objects that the last pass asked for.
	touched    map[string]struct{}
	slowSeen   map[string]string
	slowBack   map[string]struct{}
	slowLogged map[string]string
	scope      flagsource.Scope
	lastLogged string
	key        string
	errMsg     string
	// named are the flag set files that a source of this lane names and that another source owns. Only the pass of the
	// lane reads and writes them.
	named []flagsource.Ref
	specs []SourceSpec
	// roundNo numbers the passes for the backoff of missing files.
	roundNo   uint64
	started   uint64
	ended     uint64
	askedNeed uint64
	// slowRunning counts the slow reads that still run.
	slowRunning int
	// delivering is the number of the last pass that began to deliver what it read: it ends with the consumer or the
	// context, not with a read that hangs.
	delivering uint64
	// forced is the time (elapsed nanoseconds from the base of the source, plus one) of the last nudge that woke the
	// lane while it waited after a failed pass.
	forced  atomic.Int64
	backing atomic.Bool
	// forcedPass is true from a nudge that the lane took to the end of the pass that follows; forcedFails counts the
	// passes started by a nudge that failed one after the other: the floor between two nudges grows with it.
	forcedPass  atomic.Bool
	forcedFails atomic.Int64
	// unreadPasses counts the passes of a lane until one reads the place, and is [wasRead] from then on; askedWait is
	// the latest end of a wait that a store asked for and that no wait took yet, in elapsed nanoseconds from the base of
	// the source, zero when there is none (see [lane.wait]).
	unreadPasses, askedDeadline atomic.Int64
	// refusals counts the requests that the request limit of a connection refused: a pass that moved it was cut.
	refusals atomic.Int64
	// spent counts the requests that the store answered, and hard the ones that failed for another reason than the limit;
	// the passes read them to tell progress, and a failure, of the round that the limit cut.
	spent, hard atomic.Int64
	// roundPasses is the number of cut passes that paid for requests in the open round, and roundIdle the cut passes in a
	// row that paid for none.
	roundPasses, roundIdle int
	validatedMu            sync.Mutex
	// clearMisses asks the next pass to forget the backoff of the flag files that were missing.
	clearMisses atomic.Bool
	// starting is true while the first pass of the lane runs before the start deadline: its requests carry the deadline.
	starting atomic.Bool
	causesMu sync.Mutex
	// whole makes the lane look at every source and at the flag set of the bootstrap file; withDefault, at the flag set
	// of the bootstrap file only.
	whole       bool
	withDefault bool
	// roundWarned tells that the open round was warned of.
	roundWarned bool
	// unstarted tells that a pass left objects not started because no reader was free: a read that ends wakes the lane.
	unstarted bool
	// storeHeld tells that the store held a request of the pass, sending nothing, as it keeps a wait that was asked for.
	storeHeld atomic.Bool
	// otherFailed tells that the pass also failed for another reason than such a held request.
	otherFailed atomic.Bool
}

func newLane(src *Source, key string, scope flagsource.Scope, specs []SourceSpec) *lane {
	return &lane{
		Source:        src,
		key:           key,
		scope:         scope,
		specs:         specs,
		cache:         map[string]*entry{},
		misses:        map[string]miss{},
		partial:       map[string]*partialList{},
		validated:     map[string]struct{}{},
		perKeyFolders: map[string]uint64{},
		askedWake:     make(chan struct{}),
		nudge: make(
			chan struct{},
			1,
		),
		endCh:   make(chan struct{}),
		retired: make(chan struct{}),
		halted:  make(chan struct{}),
		slot: make(
			chan struct{},
			1,
		),
		readers: make(chan struct{}, max(src.cfg.Concurrency, 1)),
		results: map[uint64]error{},
	}
}

// label is how the status names the place of the lane.
func (s *lane) label() string {
	switch {
	case s.withDefault:
		return flagsource.BootstrapRef().String()
	case s.scope == (flagsource.Scope{}):
		return "no source"
	}

	return s.scope.String()
}

// floorAfter is the floor between two nudges after fails passes in a row that a nudge started and that failed.
func (s *lane) floorAfter(fails int64) time.Duration {
	floor := nudgeFloor

	for range max(fails-1, 0) {
		floor *= backoffFactor

		if limit := s.cfg.BackoffMax; limit > 0 && floor >= limit {
			return limit
		}
	}

	return floor
}

// nudged asks for a pass now on behalf of a nudge (an event that says something changed), and tells whether the lane
// takes it. The pass reads again the flag files that were missing, whatever their backoff says. A lane that waits after
// a failed pass is woken too, at most once in the floor (see [nudgeFloor]): the pass that fails again grows the backoff
// from where it was, as the pass of the schedule does.
func (s *lane) nudged() bool {
	if s.backing.Load() {
		// elapsed nanoseconds since the source was made; the plus one keeps the value away from zero, which means none
		now := int64(s.elapsed().Sub(s.base)) + 1

		last := s.forced.Load()
		if last != 0 && now-last < int64(s.floorAfter(s.forcedFails.Load())) {
			return false
		}

		s.forced.Store(now)
	}

	s.forcedPass.Store(true)
	s.clearMisses.Store(true)
	s.wake()

	return true
}

// reads tells that the place looks at objects of the connection: a source of it names the connection, the pass read an
// object of it, or the place is the flag set of the bootstrap file (or the pass of [Source.Poll], which reads every
// source).
func (s *lane) reads(connection string) bool {
	if s.whole || s.withDefault || slices.ContainsFunc(s.specs, func(spec SourceSpec) bool {
		return spec.Connection == connection
	}) {
		return true
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := s.touched[connection]

	return ok
}

func (s *lane) wake() {
	select {
	case s.nudge <- struct{}{}:
	default:
	}
}

// wakeFor asks for a pass now on behalf of a request: the pass that answers it links to the span of ctx.
func (s *lane) wakeFor(ctx context.Context) {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		s.causesMu.Lock()
		if len(s.causes) < maxCauseLinks {
			s.causes = append(s.causes, trace.Link{SpanContext: sc})
		}
		s.causesMu.Unlock()
	}

	s.wake()
}

// takeCauses returns the requests that asked for the pass that starts, and forgets them.
func (s *lane) takeCauses() []trace.Link {
	s.causesMu.Lock()
	defer s.causesMu.Unlock()

	links := s.causes
	s.causes = nil

	return links
}

// places are every source (for the rank of a flag set file) and the ones this lane looks at.
func (s *lane) places() ([]SourceSpec, []SourceSpec) {
	s.mu.Lock()
	all := slices.Clone(s.sources)
	s.mu.Unlock()

	if s.whole {
		return all, all
	}

	return all, s.specs
}

// usesDefault tells that the lane sends the flag set of the bootstrap file.
func (s *lane) usesDefault() bool { return s.whole || s.withDefault }

// loop runs the passes of the lane until ctx is done: a failed pass waits longer and longer, a pass that works
// resets that.
func (s *lane) loop(ctx context.Context, out outlet) error {
	err := poller.Run(ctx, s.loopConfig(), func(ctx context.Context) error {
		err := s.runPass(ctx, out)

		s.backing.Store(err != nil)

		return err
	})
	if err != nil && (ctx.Err() == nil || poller.Refused(err)) {
		return fmt.Errorf("polling: the poll loop did not run: %w", err)
	}

	return nil
}

// loopConfig is the schedule of the passes: the first one at once, the interval spread by the jitter, a backoff after a
// failed pass, the start phase that spreads the replicas (it shortens the wait after the first pass, so that the start
// waits for nothing), and the nudge.
func (s *lane) loopConfig() *poller.Config {
	cfg := &poller.Config{
		Interval:  s.cfg.PollInterval,
		MinWait:   MinPollInterval,
		Immediate: true,
		Wake:      s.nudge,
		Wait:      s.wait,
		Rand:      s.jitterValue,
		Backoff: poller.Backoff{
			// a cap below the doubled interval is the first wait of a failed pass
			Base:   backoffBase(s.cfg.PollInterval, s.cfg.BackoffMax),
			Factor: backoffFactor,
			Max:    s.cfg.BackoffMax,
			Floor:  backoffFloor,
			// the jitter takes up to half of the wait: the share that stays is 1 minus half of the jitter value
			Rand: func() float64 { return 1 - s.jitterValue() },
		},
	}

	if s.cfg.JitterFraction > 0 && !s.cfg.DisableJitter {
		cfg.Spread = s.cfg.JitterFraction
		cfg.StartSpread = min(s.cfg.PollInterval, maxStartPhase)
	}

	return cfg
}

// runPass runs one pass of the lane and counts it. The pass that starts after a request for one answers it.
func (s *lane) runPass(ctx context.Context, out outlet) error {
	select {
	case s.slot <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("polling: the pass did not start: %w", ctx.Err())
	}

	defer func() { <-s.slot }()

	s.mu.Lock()
	s.started++
	s.runningSince = s.now()
	//nolint:forbidigo // compares against runtime-clock StartDeadline
	s.starting.Store(s.started == 1 && time.Now().Before(s.cfg.StartDeadline))
	s.unstarted = false
	s.storeHeld.Store(false)
	s.otherFailed.Store(false)
	// the requests that asked for a pass before this one starts: it answers them, so it links to them
	causes := s.takeCauses()
	// a request for a pass that came before this one starts is answered by it: it must not leave a second pass behind
	select {
	case <-s.nudge:
	default:
	}
	s.mu.Unlock()

	if s.clearMisses.Swap(false) {
		clear(s.misses)
	}

	err := s.guardedPass(ctx, out, causes)

	s.starting.Store(false)
	s.countForced(ctx, err)
	s.countUnread()

	s.mu.Lock()
	s.ended = s.started
	answer := s.answerOf(err)
	s.lastErr = answer
	s.results[s.ended] = answer
	delete(s.results, s.ended-resultsKept)
	s.runningSince = time.Time{}
	close(s.endCh)
	s.endCh = make(chan struct{})
	s.mu.Unlock()

	return err
}

// answerOf is what a [Source.Refresh] is told of a pass. A pass that failed only as its store held requests, sending
// nothing, is a place that waits as its store asked, although its own wait starts only after the pass. A pass that
// also failed for another reason keeps its error, as does one that ended after the wait. The caller holds the lock.
func (s *lane) answerOf(err error) error {
	if err == nil || !s.storeHeld.Load() || s.otherFailed.Load() || !s.latestAsked.After(s.now()) {
		return err
	}

	return &WaitingError{Until: s.latestAsked}
}

// guardedPass runs the pass under a recover: a panic is a failed pass like any other (counted, logged once, the
// previous state stays), so the end of the pass in [lane.runPass] runs, the waiters are released and the poller backs
// off.
func (s *lane) guardedPass(ctx context.Context, out outlet, causes []trace.Link) error {
	var err error

	perr := panicguard.Call(ctx, "flag source pass", func() { err = s.pass(ctx, out, causes) })
	if perr != nil {
		s.otherFailed.Store(true)

		err = fmt.Errorf("%w: %w", ErrPass, perr)
		s.failed(ctx, err, false)

		if ctx.Err() == nil {
			out.failed(ctx, s)
		}
	}

	return err
}

// countForced counts a pass that a nudge started and that failed, for the floor of the next nudge; a pass that works
// resets it. A pass that ended with the context says nothing.
func (s *lane) countForced(ctx context.Context, err error) {
	forced := s.forcedPass.Swap(false)

	switch {
	case err == nil:
		s.forcedFails.Store(0)
	case forced && ctx.Err() == nil:
		s.forcedFails.Add(1)
	}
}

func (s *lane) pass(ctx context.Context, out outlet, causes []trace.Link) error {
	// a pass is a root span of its own, whatever the context it runs in; a request that asked for it is a link
	spanName, spanOpts := tracing.Background(tracing.ComponentFlagSource, passOperation, trace.WithLinks(causes...))

	ctx, span := s.cfg.Tracing.Tracer().Start(ctx, spanName, spanOpts...)
	defer span.End()

	res, err := s.readPass(ctx)
	if err != nil {
		s.failed(ctx, err, false)
		s.endPass(ctx, span, nil, err)

		if ctx.Err() == nil {
			out.failed(ctx, s)
		}

		return err
	}

	s.mu.Lock()
	s.delivering = s.started
	s.mu.Unlock()

	s.reportSlow(ctx)

	err = out.send(ctx, s, res)
	if err != nil {
		err = fmt.Errorf("polling: %w", err)

		s.otherFailed.Store(true)
		s.endPass(ctx, span, res, err)

		return err
	}

	s.mu.Lock()
	s.stats.Passes++
	s.stats.LastPass, s.stats.LastPassAt = s.now(), clock.Start()
	s.mu.Unlock()

	s.noteWasRead(res)

	if len(res.trouble) > 0 {
		// the pass delivered what it could: the places that failed stay as they were, and the failure is recorded
		err = fmt.Errorf("%w: %s", ErrPass, strings.Join(res.trouble, "; "))
		s.failed(ctx, err, true)
		s.endPass(ctx, span, res, err)

		return err
	}

	s.endPass(ctx, span, res, nil)

	s.mu.Lock()
	s.errMsg, s.errAt = "", time.Time{}
	recovered := s.lastLogged != ""
	s.lastLogged = ""
	s.mu.Unlock()

	if recovered {
		s.log.LogAttrs(ctx, slog.LevelInfo, "flag source recovered")
	}

	return nil
}

// readPass runs the reading of a pass under the pass timeout. A store that stalls (a body that never ends) is cut
// when the bound is reached: the requests return, the pass fails with [ErrPass] and the lane is free for the next one.
// The bound ends the reading only: delivering to the consumer runs under the context of the lane.
//
// The lane waits for every reader to return: a late result must not land in the next pass. So the bound relies on the
// stores honouring their context (the contract of [objectstore.ObjectStore]: Get and List return when it ends); a
// reader that ignores it would hold the lane. A stop never abandons a reader; only a read that the pass stopped waiting
// for at its bound is left behind (see [lane.boundedRead]): it runs on under its own limit, and its answer is applied
// by a later pass.
func (s *lane) readPass(ctx context.Context) (*passResult, error) {
	s.setLife(ctx.Done())

	readCtx, cancel := context.WithTimeout(ctx, s.cfg.PassTimeout)
	defer cancel()

	res, err := s.compute(readCtx)
	if err != nil && ctx.Err() == nil && readCtx.Err() != nil {
		return nil, fmt.Errorf("%w: the pass was abandoned after %s: %w", ErrPass, s.cfg.PassTimeout, readCtx.Err())
	}

	return res, err
}

// place is the configured place of a source for a span: its prefix or its key, with no query string or fragment (a key
// that is a path of a URL could carry a signed query).
func place(src SourceSpec) string {
	text := src.Prefix + src.Key
	if cut := strings.IndexAny(text, "?#"); cut >= 0 {
		text = text[:cut]
	}

	return text
}

// endPass puts the outcome of a pass on its span: where it looked, what it listed, what changed, and the result. A
// pass that failed, or that delivered only in part, has the error status; the description is the class of the failure,
// never its text. It builds nothing when the span records nothing.
func (s *lane) endPass(ctx context.Context, span trace.Span, res *passResult, err error) {
	if !span.IsRecording() {
		return
	}

	_, sources := s.places()

	connections := make([]string, 0, len(sources))
	prefixes := make([]string, 0, len(sources))

	for _, src := range sources {
		if !slices.Contains(connections, src.Connection) {
			connections = append(connections, src.Connection)
		}

		prefixes = append(prefixes, place(src))
	}

	attrs := []attribute.KeyValue{
		attribute.StringSlice(attrConnections, connections),
		attribute.StringSlice(attrPrefixes, prefixes),
		attribute.String(attrResult, resultOK),
	}

	switch {
	case err == nil:
	case ctx.Err() != nil:
		// the relay is stopping: the pass was cut, which is not an error
		attrs[2] = attribute.String(attrResult, resultCancelled)
	case res == nil:
		attrs[2] = attribute.String(attrResult, resultFailed)

		span.SetStatus(codes.Error, resultFailed)
	default:
		attrs[2] = attribute.String(attrResult, resultIncomplete)

		span.SetStatus(codes.Error, resultIncomplete)
	}

	if res != nil {
		// the last event of a pass is its end: the others are what changed
		attrs = append(attrs,
			attribute.Int(attrListed, res.listed),
			attribute.Int(attrChanged, res.changed),
			attribute.Int(attrIncomplete, len(res.trouble)))
	}

	span.SetAttributes(attrs...)
}

// failed records a failed pass, or a pass that failed in part, and logs a failure once until it changes.
func (s *lane) failed(ctx context.Context, err error, partial bool) {
	if ctx.Err() != nil {
		return
	}

	msg := urlredact.ErrorText(err)

	s.mu.Lock()
	s.stats.Failures++
	s.errMsg, s.errAt = msg, s.now()
	first := msg != s.lastLogged
	s.lastLogged = msg
	s.mu.Unlock()

	switch {
	case !first:
	case partial:
		s.log.LogAttrs(
			ctx,
			slog.LevelWarn,
			"flag source: part of the pass failed, what could not be read stays as it was",
			slog.String("error", msg),
		)
	default:
		s.log.LogAttrs(ctx, slog.LevelWarn, "flag source: the pass failed, the previous state stays",
			slog.String("error", msg))
	}
}

// request returns the context of one store request: during the first pass of the lane it carries the start deadline,
// and it never does after. The pass context is the parent, so a stop still ends the request as a stop; the deadline
// ends only the request, which fails as a timeout of its source. The caller calls the returned function when done.
func (s *lane) request(ctx context.Context) (context.Context, context.CancelFunc) {
	if !s.starting.Load() {
		return ctx, func() {}
	}

	return context.WithDeadline(ctx, s.cfg.StartDeadline)
}
