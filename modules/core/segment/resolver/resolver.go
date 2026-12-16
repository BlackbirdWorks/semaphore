package resolver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/breaker"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/calldecision"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/lrucache"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/shutdownbound"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

var (
	// ErrCircuitOpen is returned when the breaker of a segment is open: the lookups are Unknown and the store was
	// not called.
	ErrCircuitOpen = errors.New("resolver: circuit open")
	// ErrWaiting is wrapped, with the error of the context, when the context of a caller (or the shared call)
	// ended while it waited for the store. The lookups it waited for are Unknown; the shared call goes on for the
	// other callers until its own timeout.
	ErrWaiting = errors.New("resolver: the context ended while waiting for the store")
	// ErrClosed is returned after Shutdown: no call reaches the store.
	ErrClosed = errors.New("resolver: closed")
	// ErrOverdue is returned when too many calls to the store are running after their timeout: the lookups that needed a
	// new call are Unknown and the store was not called.
	ErrOverdue = errors.New("resolver: too many calls to the store are overdue")
	// ErrShutdown is wrapped by the error of a Shutdown that ended before the calls in flight did.
	ErrShutdown = errors.New("resolver: shutdown ended before the calls in flight")
	// ErrProviderPanic is the error of a call to the store that panicked. The value of the panic is not kept.
	ErrProviderPanic = errors.New("resolver: the store panicked")
	// ErrUnsupported is returned by Exists when the store has no such operation.
	ErrUnsupported = errors.New("resolver: the store does not support this operation")
)

// StoreError is the error of a call to the store as the callers of the resolver see it. Its message is fixed: the
// message of the store may hold an address, a key or an id, and a caller logs what it gets. The error of the store
// is still there for [errors.Is] and [errors.As].
type StoreError struct {
	// Err is the error of the store.
	Err error
}

// Error implements error.
func (*StoreError) Error() string { return "resolver: the call to the store failed" }

// Unwrap returns the error of the store.
func (e *StoreError) Unwrap() error { return e.Err }

// maxRawFactor: a raw id longer than this many times MaxIDBytes is not even normalised.
const maxRawFactor = 4

// call is the context of one shared call to the store. It does not depend on the context of the caller that
// started it, so a caller that leaves does not cancel the others; it keeps the values of that context.
type call struct {
	ctx    context.Context //nolint:containedctx // the context of one shared call, read by the callers that wait for it
	cancel context.CancelFunc
}

// flight is one lookup that a caller has sent to the store; the other callers that ask the same wait on it.
type flight struct {
	err   error
	call  *call
	done  chan struct{}
	epoch uint64
	state segment.State
}

// segState is what the resolver keeps for one segment.
type segState struct {
	notLoadedUntil time.Time
	cache          *lrucache.Cache
	brk            *breaker.Breaker
	flights        map[string]*flight
	held           atomic.Pointer[heldSet]
	holdDue        time.Time // when the held set is read next, zero for now (under mu)
	name           string
	opts           SegmentOptions
	mu             sync.Mutex
	epoch          atomic.Uint64
	recovered      atomic.Uint64 // the reconnects of the store that had succeeded when the breaker last looked while open
	joined         atomic.Uint64 // the lookups that joined the flight of another caller
	notLoadedSkips atomic.Uint64 // the lookups not asked because the segment was found not loaded
	existsBusy     bool          // an existence check of the segment is in flight (under mu)
	followed       bool          // a version was installed for the segment and has not been forgotten (under mu)
}

// NormalizeID returns the key of an id under a normalization: the bytes that the relay looks up and that a writer must
// store. An id that is not valid UTF-8 has no key when the segment normalises (ok is false): the lowering would
// replace its bytes by U+FFFD and two different ids could meet a member that holds that character. The resolver and
// the tools that write members both call it, so the two sides cannot drift.
func NormalizeID(norm Normalization, id string) (string, bool) {
	if norm != NormalizeTrimLower {
		return id, true
	}

	if !utf8.ValidString(id) {
		return "", false
	}

	return strings.ToLower(strings.TrimSpace(id)), true
}

// normalize returns the key of an id, see [NormalizeID].
func (s *segState) normalize(id string) (string, Reason) {
	key, ok := NormalizeID(s.opts.Normalize, id)
	if !ok {
		return "", ReasonInvalid
	}

	return key, ReasonNone
}

// Resolver is a [segment.Provider] with a cache, coalescing and a breaker in front of another provider. It is safe
// for concurrent use.
type Resolver struct {
	observer      Observer
	stopErr       error
	inner         atomic.Pointer[providerRef]
	states        atomic.Pointer[map[string]*segState]
	versionCursor atomic.Pointer[string]
	stopDone      chan struct{}
	wg            ctxwait.Group
	firstStop     *shutdownbound.Bound
	now           func() time.Time
	opts          Options
	maxID         int
	maxOver       int
	timeout       time.Duration
	shutdownGrace time.Duration
	overdue       atomic.Int64
	rawLimit      int
	admit         sync.RWMutex
	stopOnce      sync.Once
	mu            sync.Mutex
	panicking     atomic.Bool
	closed        bool
}

// New returns a Resolver in front of inner.
func New(inner segment.Provider, opts *Options) (*Resolver, error) {
	if inner == nil {
		return nil, ErrNilProvider
	}

	if opts == nil {
		opts = &Options{}
	}

	err := opts.validate()
	if err != nil {
		return nil, err
	}

	res := &Resolver{
		opts: *opts, observer: opts.Observer, timeout: opts.CallTimeout, maxID: opts.MaxIDBytes,
		maxOver: opts.MaxOverdue, now: opts.Now,
	}
	if res.now == nil {
		res.now = clock.Mono
	}

	if res.timeout == 0 {
		res.timeout = DefaultCallTimeout
	}

	res.inner.Store(&providerRef{Provider: inner})
	res.shutdownGrace = orDuration(opts.ShutdownGrace, DefaultShutdownGrace)

	if res.maxID == 0 {
		res.maxID = DefaultMaxIDBytes
	}

	res.rawLimit = math.MaxInt
	if res.maxID <= math.MaxInt/maxRawFactor {
		res.rawLimit = maxRawFactor * res.maxID // not overflowing: MaxIDBytes can be as large as an int
	}

	if res.maxOver == 0 {
		res.maxOver = DefaultMaxOverdue
	}

	states := make(map[string]*segState, len(opts.Segments))
	for name, seg := range opts.Segments {
		states[name] = newSegState(name, &seg)
	}

	res.states.Store(&states)

	return res, nil
}

var (
	_ segment.Provider       = (*Resolver)(nil)
	_ segment.Initializer    = (*Resolver)(nil)
	_ segment.Shutdowner     = (*Resolver)(nil)
	_ segment.Existencer     = (*Resolver)(nil)
	_ segment.HealthReporter = (*Resolver)(nil)

	_ segment.AtomicExistencer = (*Resolver)(nil)
)

// Capabilities implements [segment.Provider]: the resolver starts, stops and reports on the store behind it, and
// answers the existence check of its segments.
func (r *Resolver) Capabilities() segment.Capabilities {
	return segment.Capabilities{Initializer: r, Shutdowner: r, Existencer: r, Health: r, Atomic: r}
}

// AtomicExistence implements [segment.AtomicExistencer] by asking the store behind the resolver. It reports false
// for a store that is not an AtomicExistencer, so nothing above the resolver assumes a store: the lookups of such a
// store are answered by its own non-atomic behaviour, and the resolver's check of a segment that is not loaded (see
// [segment.Existencer]) stays a separate read.
func (r *Resolver) AtomicExistence() bool { return segment.HasAtomicExistence(r.store()) }

// PrepareReconfigure checks a new set of segments and returns the function that applies it. The function swaps, for
// every segment, one object for another: a segment whose options (the Identity among them) did not change keeps its
// cache, its breaker, its version and its calls in flight; a changed or new segment starts with an empty cache of the
// new size (no cache object at all when NoCache is set), a new breaker and no version; a segment that is no longer
// named is dropped. The neighbours of a segment never feel its change. A lookup that is in flight for a replaced
// segment finishes against the old object and its answer is not kept. The function also puts inner in place of the
// provider (nil keeps it), so that a changed segment is asked the way its new definition says.
//
// Nothing is changed until the function is called, so a caller can decide later: a generation that is built and then
// not used changes nothing of the live resolver. The functions must be called in the order of the generations; the
// caller (the engine, which builds and commits one generation at a time) holds that order.
func (r *Resolver) PrepareReconfigure(inner segment.Provider, segments map[string]SegmentOptions) (func(), error) {
	for name, seg := range segments {
		err := seg.validate(name)
		if err != nil {
			return nil, err
		}
	}

	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()

		current := *r.states.Load()
		next := make(map[string]*segState, len(segments))

		for name, seg := range segments {
			if held := current[name]; held != nil && held.opts == seg.withDefaults() {
				next[name] = held

				continue
			}

			next[name] = newSegState(name, &seg)
		}

		if inner != nil {
			r.inner.Store(&providerRef{Provider: inner})
		}

		r.states.Store(&next)
	}, nil
}

func newSegState(name string, given *SegmentOptions) *segState {
	opts := given.withDefaults()
	sst := &segState{name: name, opts: opts, flights: make(map[string]*flight)}

	if !opts.NoCache {
		sst.cache = lrucache.New(
			lrucache.Config{
				MaxEntries:  opts.MaxEntries,
				Shards:      opts.Shards,
				TTL:         opts.TTL,
				NegativeTTL: opts.NegativeTTL,
			},
		)
	}

	if !opts.NoBreaker {
		sst.brk = breaker.New(opts.BreakerFailures, opts.BreakerCooldown)
	}

	return sst
}

// pending is a lookup that the cache did not answer.
type pending struct {
	sst    *segState
	flt    *flight
	key    string
	gen    uint64
	idx    int
	state  segment.State // the answer of the cache, when hit is true
	leader bool
	hit    bool
}

// leader is a lookup that this call sends to the store.
type leader struct {
	sst *segState
	flt *flight
	key string
	gen uint64
}

// segAcc counts what happened to the lookups of one segment in one call, for the observer.
type segAcc struct {
	name                                      string
	lookups, hits, misses, coalesced, unknown int
	reason                                    Reason
}

func (a *segAcc) mark(reason Reason) {
	if a.reason == ReasonNone {
		a.reason = reason
	}
}

// segAccs holds the counts of the first segments of a call in an array, so counting does not allocate.
type segAccs struct {
	items [MaxObservedSegments]segAcc
	spill segAcc
	n     int
	// gone is true when the context of the caller ended before the call had its answers; storeFault is true when the
	// store, or the timeout of a shared call, also failed a lookup of the call. A call that only lost its caller is not
	// a failure of the store.
	gone, storeFault bool
}

func (a *segAccs) of(name string) *segAcc {
	for i := range a.n {
		if a.items[i].name == name {
			return &a.items[i]
		}
	}

	if a.n < len(a.items) {
		a.items[a.n].name = name
		a.n++

		return &a.items[a.n-1]
	}

	return &a.spill
}

// Contains implements [segment.Provider].
func (r *Resolver) Contains(ctx context.Context, lookups []segment.Lookup) error {
	return r.lookup(ctx, lookups)
}

// Inflight is a call of [Resolver.Begin] that waits for the store.
type Inflight struct {
	start   time.Time
	refusal error
	res     *Resolver
	tally   *Tally
	lookups []segment.Lookup
	pend    []pending
	accs    segAccs
	obs     CallObservation
}

// Begin is the first half of [Resolver.Contains]: it answers the lookups that the cache has and starts the call to the
// store for the others, without waiting for it. It returns nil when the call does not wait (every lookup was answered,
// or the call failed before the store): the call is complete and the error is its result. Otherwise the Inflight is the
// rest of the call: Wait ends it and returns its result, and must be called once, with the same context. Starting the
// calls of several resolvers first and waiting for them afterwards makes the wait the longest of the calls, not their
// sum, and a call that every cache answered costs no goroutine. The lookups are not empty.
func (r *Resolver) Begin(ctx context.Context, lookups []segment.Lookup) (*Inflight, error) {
	start := r.now()

	// a state that the caller left in the slice never survives a failure
	for i := range lookups {
		lookups[i].State = segment.Unknown
	}

	obs := CallObservation{Lookups: len(lookups)}

	var accs segAccs

	r.admit.RLock()

	if r.closed {
		r.admit.RUnlock()

		return nil, ErrClosed
	}

	pend, refusal, err := r.prepare(ctx, lookups, start, &obs, &accs)

	r.admit.RUnlock()

	if err == nil && waits(pend) {
		return &Inflight{
			res: r, start: start, lookups: lookups, pend: pend, refusal: refusal, obs: obs, accs: accs,
			tally: tallyOf(ctx),
		}, nil
	}

	if err == nil && len(pend) > 0 {
		// every lookup was refused (an open breaker): there is no flight to wait for
		err = refusal
	}

	if tally := tallyOf(ctx); r.observer != nil || tally != nil {
		r.report(lookups, &obs, &accs, err, start, tally)
	}

	return nil, err
}

// waits reports whether one of the lookups has a flight to wait for.
func waits(pend []pending) bool {
	return slices.ContainsFunc(pend, func(pnd pending) bool { return pnd.flt != nil })
}

// Wait is the second half of [Resolver.Contains]: it waits for the store and returns the result of the call.
func (in *Inflight) Wait(ctx context.Context) error {
	err := waitFor(ctx, in.lookups, in.pend, &in.accs)
	if err == nil && in.refusal != nil {
		err = in.refusal
	}

	if in.res.observer != nil || in.tally != nil {
		in.res.report(in.lookups, &in.obs, &in.accs, err, in.start, in.tally)
	}

	return err
}

// decision is what the breaker of a segment said to this call.
type decision struct {
	sst *segState
	gen uint64
	ok  bool
}

// waitFor reads the answers of the flights. Each lookup waits for its own flight, until the context of the caller
// ends or the call of that flight passes its own timeout (whether or not the store honours its context): a flight
// that times out leaves its lookups Unknown and the others go on waiting for theirs. An answer that is already there
// wins over a context that ended too.
func waitFor(ctx context.Context, lookups []segment.Lookup, pend []pending, accs *segAccs) error {
	var storeErrs, waitErrs []error

	for i := range pend {
		pnd := &pend[i]
		if pnd.flt == nil {
			continue
		}

		verdict, cause := awaitFlight(ctx, pnd.flt)

		switch verdict {
		case flightAnswered:
			lookups[pnd.idx].State = pnd.flt.state

			switch {
			case errors.Is(pnd.flt.err, context.Canceled):
				// the store ended the call because its caller left (a shutdown): the store did nothing wrong
				accs.gone = true

				accs.of(pnd.sst.name).mark(ReasonWaiting)

				storeErrs = appendOnce(storeErrs, pnd.flt.err)
			case pnd.flt.err != nil:
				accs.storeFault = true

				if isTimeout(pnd.flt.err) {
					accs.of(pnd.sst.name).mark(ReasonTimeout) // the store gave up at its own deadline
				} else {
					accs.of(pnd.sst.name).mark(ReasonStore)
				}

				storeErrs = appendOnce(storeErrs, pnd.flt.err)
			case pnd.flt.state == segment.Unknown:
				accs.of(pnd.sst.name).mark(ReasonUnanswered) // the store replied without an answer for it
			}
		case flightTimedOut:
			accs.storeFault = true

			accs.of(pnd.sst.name).mark(ReasonTimeout)

			waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, cause))
		case callerGone:
			accs.gone = true

			accs.of(pnd.sst.name).mark(ReasonWaiting)

			waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, cause))

			// the caller is gone: what is already known of the others is kept, and so are the causes, whatever the order
			if pnd.flt.call.ctx.Err() != nil {
				accs.storeFault = true

				waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, pnd.flt.call.ctx.Err()))
			}

			caused := len(waitErrs)

			storeErrs, waitErrs = keepAnswered(lookups, pend[i+1:], storeErrs, waitErrs)
			accs.storeFault = accs.storeFault || len(storeErrs) > 0 || len(waitErrs) > caused

			return joinCauses(storeErrs, waitErrs)
		}
	}

	return joinCauses(storeErrs, waitErrs)
}

// isTimeout reports whether a store ended a call at a deadline: its own timeout or the one of the shared call.
func isTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded)
}

// appendOnce adds an error unless the same one is there: the lookups of a call share its error.
func appendOnce(errs []error, err error) []error {
	if slices.Contains(errs, err) {
		return errs
	}

	return append(errs, err)
}

// joinCauses joins every cause, the errors of the store first and then the waits, so that a caller can detect each
// of them with [errors.Is] whatever the order of its lookups.
func joinCauses(storeErrs, waitErrs []error) error {
	return errors.Join(append(slices.Clone(storeErrs), waitErrs...)...)
}

// keepAnswered sets the lookups whose flights are already done: the caller leaves, and what it has keeps its answer.
// It returns the errors with the causes of the other flights: the error of a flight that completed with one, and the
// timeout of a flight that is past its deadline.
func keepAnswered(lookups []segment.Lookup, rest []pending, storeErrs, waitErrs []error) ([]error, []error) {
	for i := range rest {
		flt := rest[i].flt
		if flt == nil {
			continue
		}

		switch {
		case isDone(flt):
			lookups[rest[i].idx].State = flt.state

			if flt.err != nil {
				storeErrs = appendOnce(storeErrs, flt.err)
			}
		case flt.call.ctx.Err() != nil:
			waitErrs = append(waitErrs, fmt.Errorf("%w: %w", ErrWaiting, flt.call.ctx.Err()))
		}
	}

	return storeErrs, waitErrs
}

// flightVerdict is how the wait for one flight ended.
type flightVerdict uint8

const (
	flightAnswered flightVerdict = iota
	flightTimedOut
	callerGone
)

// awaitFlight waits for a flight, and tells how the wait ended and, when it did not end with an answer, why.
func awaitFlight(ctx context.Context, flt *flight) (flightVerdict, error) {
	if isDone(flt) {
		return flightAnswered, nil
	}

	select {
	case <-flt.done:
		return flightAnswered, nil
	case <-ctx.Done():
		if isDone(flt) {
			return flightAnswered, nil // the answer came together with the end of the context
		}

		return callerGone, fmt.Errorf("%w", ctx.Err())
	case <-flt.call.ctx.Done():
		if isDone(flt) {
			return flightAnswered, nil
		}

		return flightTimedOut, fmt.Errorf("%w", flt.call.ctx.Err())
	}
}

func isDone(flt *flight) bool {
	select {
	case <-flt.done:
		return true
	default:
		return false
	}
}

// Invalidate drops the cached answers of a segment, the memory of a segment that was not loaded, and detaches the
// calls that are in flight for it: their answers are not cached, and a caller that comes after Invalidate asks the
// store again instead of joining them. It is the seam for a change notification: whatever learns that the members
// of a segment changed (a new version of the set, a sync of the tooling) calls it.
func (r *Resolver) Invalidate(name string) {
	sst := (*r.states.Load())[name]
	if sst == nil {
		return
	}

	sst.mu.Lock()
	defer sst.mu.Unlock()

	sst.epoch.Add(1)
	sst.flights = make(map[string]*flight)
	sst.notLoadedUntil = time.Time{}
	sst.dropHeld()

	if sst.cache != nil {
		sst.cache.Clear()
	}
}

// SegmentStatus is the state of one segment of the resolver.
type SegmentStatus struct {
	// HeldAt is when the held set was read, in UTC; the zero time when none is held.
	HeldAt time.Time
	// Version is the segment version that cached answers must match, empty when none was learned.
	Version string
	// MaxEntries and Shards are the settings of the cache that the segment runs with.
	MaxEntries int
	Shards     int
	// Failures is the number of consecutive failed calls counted by a closed breaker.
	Failures int
	// Entries is the number of cached answers.
	Entries int
	// HeldMembers is the number of members of the held set, zero when none is held.
	HeldMembers int
	// TTL and NegativeTTL are the settings of the cache that the segment runs with.
	TTL         time.Duration
	NegativeTTL time.Duration
	// Joined is the number of lookups that joined the call of another caller since the start.
	Joined uint64
	// NotLoaded is the number of lookups not asked because the segment was recently found not loaded.
	NotLoaded uint64
	// Breaker is the state of the breaker, BreakerClosed when there is none.
	Breaker BreakerState
	// CacheOff is true for a segment that has no cache: its Entries stay zero and every lookup goes to the store.
	CacheOff bool
	// Held is true while the segment holds its whole set in memory and answers every lookup from it, with no call to
	// the store. Entries is zero then.
	Held bool
}

// Status is a snapshot of the resolver.
type Status struct {
	// Segments is the state of each segment that was configured or looked up.
	Segments map[string]SegmentStatus
	// Running is the number of shared calls to the store that have not returned.
	Running int
	// Overdue is the number of those that are running after their context ended: a store that ignores its context.
	Overdue int
	// Closed is true after Shutdown.
	Closed bool
}

// Status returns a snapshot of the breakers and the caches.
func (r *Resolver) Status() Status {
	states := *r.states.Load()
	status := Status{
		Segments: make(map[string]SegmentStatus, len(states)),
		Running:  r.wg.Running(),
		Overdue:  int(r.overdue.Load()),
	}

	r.admit.RLock()
	status.Closed = r.closed
	r.admit.RUnlock()

	for name, sst := range states {
		seg := SegmentStatus{Joined: sst.joined.Load(), NotLoaded: sst.notLoadedSkips.Load()}

		if sst.brk != nil {
			seg.Breaker, seg.Failures = sst.brk.Snapshot()
		}

		seg.CacheOff = sst.cache == nil
		seg.TTL, seg.NegativeTTL = sst.opts.TTL, sst.opts.NegativeTTL
		seg.MaxEntries, seg.Shards = sst.opts.MaxEntries, sst.opts.Shards

		if held := sst.held.Load(); held != nil && r.now().Sub(held.readAt) < sst.opts.TTL {
			seg.Held, seg.HeldMembers, seg.HeldAt = true, held.members.Len(), held.at
		}

		if sst.cache != nil {
			seg.Entries = sst.cache.Len()
			seg.Version = sst.cache.Current()
		}

		status.Segments[name] = seg
	}

	return status
}

// Health implements [segment.HealthReporter]: the health of the store when it reports one, and whether the resolver is
// closed.
func (r *Resolver) Health() segment.Health {
	health := segment.Health{Ready: true}

	if reporter := r.store().Capabilities().Health; reporter != nil {
		health = reporter.Health()
	}

	r.admit.RLock()
	defer r.admit.RUnlock()

	health.Closed = health.Closed || r.closed

	return health
}

// wrapStore wraps an error of the store in a StoreError, whose message is fixed.
func wrapStore(err error) error {
	if err == nil {
		return nil
	}

	return &StoreError{Err: err}
}

// Init calls Init of the store when it has one.
func (r *Resolver) Init(ctx context.Context) error {
	init := r.store().Capabilities().Initializer
	if init == nil {
		return nil
	}

	leave, err := r.enter()
	if err != nil {
		return err
	}

	defer leave()

	return wrapStore(r.guard(ctx, func() error { return init.Init(ctx) }))
}

// Exists asks the store whether the segments are loaded. It returns ErrUnsupported when the store cannot tell.
func (r *Resolver) Exists(ctx context.Context, names []string) ([]segment.State, error) {
	existencer := r.store().Capabilities().Existencer
	if existencer == nil {
		return nil, ErrUnsupported
	}

	leave, err := r.enter()
	if err != nil {
		return nil, err
	}

	defer leave()

	var states []segment.State

	err = r.guard(ctx, func() error {
		var existsErr error

		states, existsErr = existencer.Exists(ctx, names)

		return existsErr //nolint:wrapcheck // wrapped below
	})
	if err != nil {
		return nil, wrapStore(err) // nothing a store that failed or panicked set is trusted
	}

	return states, nil
}

// Shutdown stops accepting calls, waits for the calls to the store that are in flight (until ctx ends), and calls
// Shutdown of the store once. After it started, no call reaches the store: Contains returns ErrClosed. A second
// Shutdown waits again for the calls in flight, and returns nil when they are done.
func (r *Resolver) Shutdown(ctx context.Context) error {
	r.admit.Lock()
	if !r.closed {
		r.closed = true
		r.firstStop = &shutdownbound.Bound{At: r.now()}
		r.firstStop.Deadline, _ = ctx.Deadline()
	}

	first := *r.firstStop
	r.admit.Unlock()

	err := r.wg.Wait(ctx)
	if err != nil {
		return fmt.Errorf("%w: %d calls still running: %w", ErrShutdown, r.wg.Running(), ctx.Err())
	}

	stopper := r.store().Capabilities().Shutdowner
	if stopper == nil {
		return nil
	}

	// the store's Shutdown runs once, in its own goroutine, and every caller waits for it under its own context
	r.stopOnce.Do(func() {
		r.stopDone = make(chan struct{})

		go func() {
			defer close(r.stopDone)

			// not under the context of this caller: another caller may be waiting for the result, and each caller is
			// bounded by its own context below
			shutdownCtx, cancel := first.Context(ctx, r.now(), r.shutdownGrace)
			defer cancel()

			r.stopErr = r.guard(shutdownCtx, func() error { return stopper.Shutdown(shutdownCtx) })
		}()
	})

	select {
	case <-r.stopDone: // finished already: that wins over a context that ended too
		return r.stopErr
	default:
	}

	select {
	case <-r.stopDone:
		return r.stopErr
	case <-ctx.Done():
		return fmt.Errorf("%w: the shutdown of the store did not finish: %w", ErrShutdown, ctx.Err())
	}
}

func (r *Resolver) lookup(ctx context.Context, lookups []segment.Lookup) error {
	if len(lookups) == 0 {
		return nil
	}

	in, err := r.Begin(ctx, lookups)
	if in == nil {
		return err
	}

	return in.Wait(ctx)
}

// store is the provider that the resolver asks now: the one it was made with, or the one of the last reconfiguration.
func (r *Resolver) store() *providerRef { return r.inner.Load() }

// providerRef holds the provider of a resolver, so that it can be swapped atomically.
type providerRef struct{ segment.Provider }

// state returns the state of a segment, and creates it with the default settings the first time a segment that
// the options do not name is looked up.
func (r *Resolver) state(name string) *segState {
	if sst := (*r.states.Load())[name]; sst != nil {
		return sst
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	current := *r.states.Load()
	if sst := current[name]; sst != nil {
		return sst
	}

	next := make(map[string]*segState, len(current)+1)
	maps.Copy(next, current)

	sst := newSegState(name, &r.opts.Default)
	next[name] = sst
	r.states.Store(&next)

	return sst
}

// register joins the flight of each lookup, or opens one when the breaker lets it. It returns what it refused (the
// breaker of a segment dropped a lookup, or too many calls are overdue) and the shared call that the new flights
// belong to (nil when there is none). The cache is looked at again under the lock of the registration: an answer
// that was filled since the first look costs no second call.
func (r *Resolver) register(
	ctx context.Context, pend []pending, now time.Time, obs *CallObservation, accs *segAccs,
) (*call, error) {
	var memo [4]decision

	decided := memo[:0]

	var (
		refusal error
		shared  *call
	)

	for i := range pend {
		pnd := &pend[i]
		sst := pnd.sst
		acc := accs.of(sst.name)

		sst.mu.Lock()

		flt := sst.flights[pnd.key]

		// a flight whose shared deadline passed without an answer is not joined: it is detached, so that a retry
		// makes a call of its own (the breaker and the overdue bound decide whether it may); the old call, when it
		// returns, settles only itself
		if flt != nil && !isDone(flt) && flt.call.ctx.Err() != nil {
			delete(sst.flights, pnd.key)

			flt = nil
		}

		if flt != nil {
			sst.joined.Add(1)
			sst.mu.Unlock()

			pnd.flt = flt
			obs.Coalesced++
			acc.coalesced++

			continue
		}

		handled, refused := r.skip(pnd, now, obs, acc)
		if handled {
			if refused != nil && refusal == nil {
				refusal = refused
			}

			continue
		}

		ok, gen := r.allowed(sst, &decided, now)
		if !ok {
			sst.mu.Unlock()

			obs.ShortCircuited++

			acc.mark(ReasonCircuitOpen)

			refusal = ErrCircuitOpen

			continue
		}

		if shared == nil {
			shared = newCall(ctx, r.timeout)
		}

		flt = &flight{done: make(chan struct{}), call: shared, epoch: sst.epoch.Load()}
		sst.flights[pnd.key] = flt
		sst.mu.Unlock()

		pnd.flt, pnd.leader, pnd.gen = flt, true, gen
		obs.Misses++
		acc.misses++
	}

	return shared, refusal
}

// skip handles the lookups that need no call: an answer that the cache has since the first look, a segment found not
// loaded recently, and too many calls overdue. It is called with the lock of the segment held and releases it when it
// handled the lookup. It returns what it refused, if anything.
func (r *Resolver) skip(pnd *pending, now time.Time, obs *CallObservation, acc *segAcc) (bool, error) {
	sst := pnd.sst

	if sst.cache != nil {
		state, ok := sst.cache.Get(pnd.key, now)
		if ok {
			sst.mu.Unlock()

			pnd.hit, pnd.state = true, state
			obs.Hits++
			acc.hits++

			return true, nil
		}
	}

	if now.Before(sst.notLoadedUntil) {
		sst.mu.Unlock()
		sst.notLoadedSkips.Add(1)

		obs.NotLoaded++

		acc.mark(ReasonNotLoaded)

		return true, nil
	}

	if int(r.overdue.Load()) >= r.maxOver {
		sst.mu.Unlock()

		obs.ShortCircuited++

		acc.mark(ReasonOverdue)

		return true, ErrOverdue
	}

	return false, nil
}

func newCall(ctx context.Context, timeout time.Duration) *call {
	callCtx, cancel := segment.WithBudget(context.WithoutCancel(ctx), timeout)

	return &call{ctx: callCtx, cancel: cancel}
}

// allowed asks the breaker of the segment once for each call: a probe is one permission for the whole call.
func (r *Resolver) allowed(sst *segState, decided *[]decision, now time.Time) (bool, uint64) {
	if sst.brk == nil {
		return true, 0
	}

	for _, d := range *decided {
		if d.sst == sst {
			return d.ok, d.gen
		}
	}

	r.reviveBreaker(sst)

	ok, gen, tr := sst.brk.Allow(now)
	r.emit(sst, tr)

	*decided = append(*decided, decision{sst: sst, ok: ok, gen: gen})

	return ok, gen
}

// reviveBreaker lets an open breaker probe at once when the store has opened its lost connection again since the
// breaker last looked while open: the reconnect succeeded on a real answer of the store, so waiting for the cool-down
// would only keep clients from a store that answers. The breaker stays open until the probe succeeds; a store that is
// down opens no connection, so a real outage changes nothing. A recovery that is older than the breaker lets one
// probe through early, once: the probe is what the breaker sends at the end of the cool-down anyway.
func (r *Resolver) reviveBreaker(sst *segState) {
	if state, _ := sst.brk.Snapshot(); state != breaker.Open {
		return
	}

	reporter := r.store().Capabilities().Reconnect
	if reporter == nil {
		return
	}

	done := reporter.Reconnects().Succeeded
	if sst.recovered.Swap(done) != done {
		sst.brk.Revive()
	}
}

// storeFailed tells the observer that a call to the store failed: once for each call, from the call itself, so that it
// counts whether or not a caller is still waiting for it.
func (r *Resolver) storeFailed() {
	if r.observer != nil {
		r.observer.ObserveStoreFailure()
	}
}

func (r *Resolver) emit(sst *segState, tr breaker.Transition) {
	if tr.Changed && r.observer != nil {
		r.observer.ObserveBreaker(BreakerEvent{Segment: sst.name, From: tr.From, To: tr.To})
	}
}

// run is the shared call to the store.
func (r *Resolver) run(shared *call, leaders []leader) {
	defer r.wg.Done()
	defer shared.cancel()

	if panicguard.Call(shared.ctx, "segment resolver run", func() {
		r.runGuarded(shared, leaders)
	}) != nil {
		// Ensure every flight's done channel closes if internal settle/deliver panics so waiters never hang.
		for i := range leaders {
			lead := &leaders[i]

			lead.sst.mu.Lock()
			if lead.sst.flights[lead.key] == lead.flt {
				delete(lead.sst.flights, lead.key)
			}

			lead.sst.mu.Unlock()

			if lead.sst.brk != nil {
				lead.sst.brk.Record(lead.gen, breaker.Neutral, time.Time{})
			}

			select {
			case <-lead.flt.done:
			default:
				if lead.flt.err == nil {
					lead.flt.err = ErrProviderPanic
				}

				close(lead.flt.done)
			}
		}
	}
}

func (r *Resolver) runGuarded(shared *call, leaders []leader) {
	// A store that ignores its context keeps running after the deadline: it is a failure of the store from the moment
	// it is overdue, not when (if ever) it returns, so that the breaker stops the new calls while the stuck ones are
	// still out. The breaker is told before the counter moves, so a reader that sees the counter sees the failure
	// too. The store's return and the deadline are decided under one lock (see callState).
	state := &calldecision.Decision{}
	fired := make(chan struct{})
	stop := context.AfterFunc(shared.ctx, func() {
		defer close(fired)

		state.Expire(func() {
			r.settleOverdue(leaders, r.now())
			r.overdue.Add(1)
		})
	})

	sub := make([]segment.Lookup, len(leaders))
	for i := range leaders {
		sub[i] = segment.Lookup{Segment: leaders[i].sst.name, ID: leaders[i].key}
	}

	callErr := r.call(shared.ctx, sub)

	late := r.disarm(state, stop, fired)

	if errors.Is(callErr, ErrProviderPanic) {
		// a store that panicked is not trusted: nothing it set counts
		for i := range sub {
			sub[i].State = segment.Unknown
		}
	} else if callErr != nil {
		callErr = &StoreError{Err: callErr}
	}

	now := r.now()

	neutral := r.settle(leaders, sub, callErr, now, late)

	defer r.confirmNotLoaded(shared.ctx, neutral, now) // after the answers are delivered: it holds nobody back

	deliver(leaders, sub, callErr, now)
}

// deliver hands the answers of the call to the flights: it gives each waiter its answer, and writes the cache only
// for the flights that the call still owns.
func deliver(leaders []leader, sub []segment.Lookup, callErr error, now time.Time) {
	for i := range leaders {
		lead := &leaders[i]
		state := sub[i].State

		if !state.Valid() {
			state = segment.Unknown
		}

		lead.flt.state = state

		if state == segment.Unknown {
			lead.flt.err = callErr
		}

		lead.sst.mu.Lock()

		// The call writes the cache only while it still owns its flight, checked under the lock of the write. A flight
		// that Invalidate or an expired deadline detached has been replaced (or has been replaced and finished): its
		// late result settles its own waiters and writes nothing, so it cannot overwrite a fresher answer.
		owned := lead.sst.flights[lead.key] == lead.flt
		if owned {
			delete(lead.sst.flights, lead.key)
		}

		if owned && lead.sst.cache != nil && lead.sst.epoch.Load() == lead.flt.epoch {
			lead.sst.cache.Put(lead.key, state, now)
		}

		lead.sst.mu.Unlock()

		close(lead.flt.done)
	}
}

// disarm ends the deadline of a shared call after the store returned, and tells whether the deadline had fired first.
// The decision is taken under the lock of the state: a return that comes first makes the deadline callback record
// nothing, a deadline that comes first makes the late return count for nothing.
func (r *Resolver) disarm(state *calldecision.Decision, stop func() bool, fired <-chan struct{}) bool {
	late := state.Return()

	if !stop() {
		<-fired // the deadline callback is running or ran: it has seen the decision above
	}

	if late {
		r.overdue.Add(-1)
	}

	return late
}

// guard runs a call to the store and turns a panic into ErrProviderPanic: every call that the resolver makes to the
// store goes through it (Contains, Exists, Init, Shutdown), so a store that panics can never take a worker of the
// resolver, or the process, down. The value of the panic is not kept. The record of the panic (its type and the stack,
// through the logger of ctx) is written when the store starts to panic, not for every call after it: the state flips
// back when a call returns without a panic, so a later fault is logged again.
func (r *Resolver) guard(ctx context.Context, run func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = ErrProviderPanic

			if r.panicking.CompareAndSwap(false, true) {
				panicguard.Report(ctx, "segment store call", recovered)
			}

			return
		}

		if r.panicking.Load() {
			r.panicking.Store(false)
		}
	}()

	return run()
}

func (r *Resolver) call(ctx context.Context, sub []segment.Lookup) error {
	return r.guard(ctx,
		func() error { return r.store().Contains(ctx, sub) },
	)
}

// segmentResult is how a call went for the lookups of one segment.
type segmentResult struct {
	sst     *segState
	flt     *flight
	gen     uint64
	total   int
	unknown int
}

// settle tells the breaker of each segment of the call how it went. A segment failed when the call failed and left
// one of its lookups unanswered. When the store replied without error and every lookup of a segment is Unknown, the
// segment is not loaded: that is neither a success nor a failure of the store, and the segment is not asked again
// for a while.
func (r *Resolver) settle(
	leaders []leader,
	sub []segment.Lookup,
	callErr error,
	now time.Time,
	late bool,
) []*segmentResult {
	var results []segmentResult

	for i := range leaders {
		res := resultOf(&results, leaders[i])

		res.total++

		if !sub[i].State.Valid() || sub[i].State == segment.Unknown {
			res.unknown++
		}
	}

	var neutral []*segmentResult

	failed := false

	for i := range results {
		res := &results[i]
		verdict := breaker.Success

		switch {
		case res.unknown == 0:
		case errors.Is(callErr, context.Canceled):
			// the call ended because the caller left: it says nothing of the store
			verdict = breaker.Neutral
		case callErr != nil:
			verdict = breaker.Failure
			failed = true
		case res.unknown == res.total:
			verdict = breaker.Neutral

			neutral = append(neutral, res)
		}

		// a call that was overdue was counted as a failure when it became overdue: its late result counts once
		if res.sst.brk != nil && !late {
			r.emit(res.sst, res.sst.brk.Record(res.gen, verdict, now))
		}
	}

	// a call that was overdue was counted when it became overdue
	if failed && !late {
		r.storeFailed()
	}

	return neutral
}

// settleOverdue records a failure for each segment of a call that passed its timeout without returning.
func (r *Resolver) settleOverdue(leaders []leader, now time.Time) {
	r.storeFailed()

	var seen []*segState

	for i := range leaders {
		sst := leaders[i].sst
		if sst.brk == nil || slices.Contains(seen, sst) {
			continue
		}

		seen = append(seen, sst)

		r.emit(sst, sst.brk.Record(leaders[i].gen, breaker.Failure, now))
	}
}

// resultOf returns the result of the segment of a leader, and adds it when it is the first lookup of that segment.
func resultOf(results *[]segmentResult, lead leader) *segmentResult {
	for j := range *results {
		if (*results)[j].sst == lead.sst {
			return &(*results)[j]
		}
	}

	*results = append(*results, segmentResult{sst: lead.sst, flt: lead.flt, gen: lead.gen})

	return &(*results)[len(*results)-1]
}

// confirmNotLoaded asks the store, through the optional Existencer of the seam, about the segments whose lookups all
// came back Unknown without an error. A segment is remembered as not loaded only when the store says so itself
// (NotMember): an unanswered lookup alone says nothing about the segment. A store without Existencer is never
// inferred about.
func (r *Resolver) confirmNotLoaded(ctx context.Context, neutral []*segmentResult, now time.Time) {
	existencer := r.store().Capabilities().Existencer
	if existencer == nil || len(neutral) == 0 {
		return
	}

	// at most one check in flight per segment: a lookup that finds one running skips its own, so a store that hangs
	// in Exists leaves one overdue check for the segment, not one for each lookup. The check ends when the store
	// returns, not at its deadline.
	claimed := make([]*segmentResult, 0, len(neutral))
	names := make([]string, 0, len(neutral))

	for _, res := range neutral {
		if res.sst.claimExists() {
			claimed = append(claimed, res)
			names = append(names, res.sst.name)
		}
	}

	if len(claimed) == 0 {
		return
	}

	answers, err := r.existsCall(ctx, existencer, names)

	for _, res := range claimed {
		res.sst.releaseExists()
	}

	if err != nil || len(answers) != len(claimed) {
		return // an unsuccessful check (an error, a panic, a timeout) says nothing about the segments
	}

	for i, res := range claimed {
		if answers[i] == segment.NotMember {
			rememberNotLoaded(res, now)
		}
	}
}

// claimExists reports whether the caller may run the existence check of the segment: false when one is in flight.
func (s *segState) claimExists() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.existsBusy {
		return false
	}

	s.existsBusy = true

	return true
}

// releaseExists ends the claim of claimExists.
func (s *segState) releaseExists() {
	s.mu.Lock()
	s.existsBusy = false
	s.mu.Unlock()
}

// existsCall asks the store through Exists under the call timeout, with the same accounting as a lookup: a check that
// ignores its deadline counts as overdue until it returns, so it counts toward MaxOverdue, and it is guarded against
// a panic.
func (r *Resolver) existsCall(
	ctx context.Context, existencer segment.Existencer, names []string,
) ([]segment.State, error) {
	callCtx, cancel := segment.WithBudget(context.WithoutCancel(ctx), cmp.Or(r.opts.ExistsTimeout, r.timeout))
	defer cancel()

	state := &calldecision.Decision{}
	fired := make(chan struct{})
	stop := context.AfterFunc(callCtx, func() {
		defer close(fired)

		state.Expire(func() { r.overdue.Add(1) })
	})

	var answers []segment.State

	err := r.guard(callCtx, func() error {
		var existsErr error

		answers, existsErr = existencer.Exists(callCtx, names)

		return existsErr //nolint:wrapcheck // only its being nil is looked at
	})

	if late := r.disarm(state, stop, fired); late {
		return nil, ErrWaiting // an answer that came after the deadline says nothing
	}

	return answers, err
}

// rememberNotLoaded makes the segment skip the store for the negative TTL, unless Invalidate ran meanwhile.
func rememberNotLoaded(res *segmentResult, now time.Time) {
	res.sst.mu.Lock()
	defer res.sst.mu.Unlock()

	if res.sst.epoch.Load() == res.flt.epoch {
		res.sst.notLoadedUntil = now.Add(res.sst.opts.NegativeTTL)
	}
}

func (r *Resolver) report(
	lookups []segment.Lookup, obs *CallObservation, accs *segAccs, err error, start time.Time, tally *Tally,
) {
	for i := range lookups {
		if lookups[i].State == segment.Unknown {
			obs.Unknown++
			accs.of(lookups[i].Segment).unknown++
		}
	}

	for i := range accs.n {
		if r.observer == nil {
			break
		}

		acc := &accs.items[i]
		r.observer.ObserveSegment(SegmentObservation{
			Segment: acc.name, Lookups: acc.lookups, Hits: acc.hits, Misses: acc.misses,
			Coalesced: acc.coalesced, Unknown: acc.unknown, Failure: acc.reason,
		})
	}

	obs.Duration = r.now().Sub(start)
	// a caller that left is not a failure of the store: it is counted in the unknown lookups, as waiting
	obs.Failed = err != nil && (!accs.gone || accs.storeFault)

	if tally != nil {
		tally.add(obs)
	}

	if r.observer != nil {
		r.observer.ObserveCall(*obs)
	}
}

// prepare answers what the cache has, and sends the rest to the store: it joins the flights that exist, opens the
// ones that the breaker allows and starts the shared call. It runs under the admission lock, so a call that is
// started is waited for by Shutdown.
func (r *Resolver) prepare(
	ctx context.Context, lookups []segment.Lookup, now time.Time, obs *CallObservation, accs *segAccs,
) ([]pending, error, error) {
	var pend []pending

	for i := range lookups {
		sst := r.state(lookups[i].Segment)
		acc := accs.of(lookups[i].Segment)
		acc.lookups++

		// a guard before the work of normalising: what the store and the cache see is the normalised id, which is
		// checked below
		if len(lookups[i].ID) > r.rawLimit {
			obs.Oversized++

			acc.mark(ReasonOversized)

			continue
		}

		key, reason := sst.normalize(lookups[i].ID)
		if reason == ReasonNone && key == "" && lookups[i].ID != "" {
			reason = ReasonInvalid // an id that trims to nothing names no member; the store is not asked for ""
		}

		if reason != ReasonNone {
			obs.Invalid++

			acc.mark(reason)

			continue
		}

		if len(key) > r.maxID {
			obs.Oversized++

			acc.mark(ReasonOversized)

			continue
		}

		state, answered := sst.answer(key, now)
		if answered {
			lookups[i].State = state
			obs.Hits++
			acc.hits++

			continue
		}

		pend = append(pend, pending{sst: sst, key: key, idx: i})
	}

	if len(pend) == 0 {
		return nil, nil, nil
	}

	// a caller that is gone does not start a call; what the cache had was answered above
	if ctx.Err() != nil {
		accs.gone = true

		for i := range pend {
			accs.of(pend[i].sst.name).mark(ReasonWaiting)
		}

		return nil, nil, fmt.Errorf("%w: %w", ErrWaiting, ctx.Err())
	}

	shared, refusal := r.register(ctx, pend, now, obs, accs)
	if shared != nil {
		obs.StoreCalls = 1 // the only call to the store that this caller makes: one batch for all its misses

		r.start(shared, pend)
	}

	for i := range pend {
		if pend[i].hit {
			lookups[pend[i].idx].State = pend[i].state
		}
	}

	return pend, refusal, nil
}

// start runs the shared call of the leaders in pend.
func (r *Resolver) start(shared *call, pend []pending) {
	var leaders []leader

	for i := range pend {
		if pend[i].leader {
			leaders = append(leaders, leader{sst: pend[i].sst, flt: pend[i].flt, key: pend[i].key, gen: pend[i].gen})
		}
	}

	r.wg.Add()

	go r.run(shared, leaders)
}

// enter admits a call to the store that is not a lookup (Init, Exists) under the same lock as the lookups: nothing
// reaches the store once Shutdown has started, and Shutdown waits for the calls that were admitted. The returned
// function ends the call.
func (r *Resolver) enter() (func(), error) {
	r.admit.RLock()
	defer r.admit.RUnlock()

	if r.closed {
		return nil, ErrClosed
	}

	r.wg.Add()

	return r.wg.Done, nil
}
