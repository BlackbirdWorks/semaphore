package resolver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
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
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// maxShrink is the most that lower-casing can shrink the bytes of a valid UTF-8 text (U+212A, 3 bytes, lowers to "k").
const maxShrink = 3

var (
	// ErrCircuitOpen is returned when the breaker of a segment is open: the lookups are Unknown and the store was
	// not called.
	ErrCircuitOpen = errors.New("resolver: circuit open")
	// ErrOverLimit is returned when every place of the [Gate] of the connection is taken: the lookups that needed a
	// call of their own are Unknown and the store was not called.
	ErrOverLimit = errors.New("resolver: over the concurrency limit of the connection")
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

var (
	_ segment.Provider       = (*Resolver)(nil)
	_ segment.Initializer    = (*Resolver)(nil)
	_ segment.Shutdowner     = (*Resolver)(nil)
	_ segment.Existencer     = (*Resolver)(nil)
	_ segment.HealthReporter = (*Resolver)(nil)

	_ segment.AtomicExistencer = (*Resolver)(nil)
)

// StoreError is the error of a call to the store as the callers of the resolver see it. Its message is fixed: the
// message of the store may hold an address, a key or an id, and a caller logs what it gets. The error of the store
// is still there for [errors.Is] and [errors.As].
type StoreError struct {
	// Err is the error of the store.
	Err error
}

// call is the context of one shared call to the store. It does not depend on the context of the caller that
// started it, so a caller that leaves does not cancel the others; it keeps the values of that context.
type call struct {
	ctx     context.Context //nolint:containedctx // the context of one shared call, passed to the store
	waitCtx context.Context //nolint:containedctx // ends DefaultWaitGrace after ctx, for waiters and overdue timer
	cancel  context.CancelFunc
	// gate holds the place of the call until it is over, nil when there is no cap
	gate *Gate
}

// flight is one lookup that a caller has sent to the store; the other callers that ask the same wait on it.
type flight struct {
	err   error
	call  *call
	done  chan struct{}
	epoch uint64
	state segment.State
	// absent is true when the answer is Unknown because the store says the segment does not exist (see
	// [segment.Lookup.Absent]).
	absent bool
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
	recovered      uint64        // the highest count of succeeded reconnects an open breaker has seen (under mu)
	joined         atomic.Uint64 // the lookups that joined the flight of another caller
	notLoadedSkips atomic.Uint64 // the lookups not asked because the segment was found not loaded
	existsBusy     bool          // an existence check of the segment is in flight (under mu)
	absent         bool          // the last answer of the store was "the segment does not exist" (under mu)
	followed       bool          // a version was installed for the segment and has not been forgotten (under mu)
	unsupported    atomic.Bool   // true while metadata format is unsupported: lookups answer Unknown without store call
	oversize       OversizeLog   // the line about an id over the limit
}

// Resolver is a [segment.Provider] with a cache, coalescing and a breaker in front of another provider. It is safe
// for concurrent use.
type Resolver struct {
	observer       Observer
	gate           *Gate
	stopErr        error
	inner          atomic.Pointer[providerRef]
	states         atomic.Pointer[map[string]*segState]
	versionCursor  atomic.Pointer[string]
	stopDone       chan struct{}
	wg             ctxwait.Group
	firstStop      *shutdownbound.Bound
	now            func() time.Time
	opts           Options
	maxID          int
	maxOver        int
	timeout        time.Duration
	shutdownGrace  time.Duration
	overdue        atomic.Int64
	admit          sync.RWMutex
	stopOnce       sync.Once
	mu             sync.Mutex
	panicking      atomic.Bool
	absentSegments atomic.Int32 // the segments whose last answer was "does not exist" (state change lines)
	closed         bool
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
	absent bool // not asked: the store said recently that the segment does not exist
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

// providerRef holds the provider of a resolver, so that it can be swapped atomically.
type providerRef struct{ segment.Provider }

// admitLines are the lines that an admission made due: they are written after its locks are given back.
type admitLines struct {
	oversized []oversizedID
	gate      gateLine
}

// oversizedID is the line that is due about an id over the limit.
type oversizedID struct {
	sst    *segState
	length int
}

// Error implements error.
func (*StoreError) Error() string { return "resolver: the call to the store failed" }

// Unwrap returns the error of the store.
func (e *StoreError) Unwrap() error { return e.Err }

// NormalizeID returns the key of an id under a normalization: the bytes that the relay looks up and that a writer must
// store. An id that is not valid UTF-8 has no key when the segment normalises (ok is false): the lowering would
// replace its bytes by U+FFFD and two different ids could meet a member that holds that character. The resolver and
// the tools that write members both call it, so the two sides cannot drift.
func NormalizeID(norm Normalization, id string) (string, bool) {
	if norm != NormalizeTrimLower {
		return id, true
	}

	if isNormalizedASCII(id) {
		return id, true
	}

	if !utf8.ValidString(id) {
		return "", false
	}

	return strings.ToLower(strings.TrimSpace(id)), true
}

// KeyWithin is [NormalizeID] with the one length rule of the relay and the writers: the length that counts is the
// length of the NORMALISED key, never of the raw id, and a key longer than maxID bytes can never be stored. It returns
// the key, ok (false for an id with no key, see [NormalizeID]) and tooLong (true for a key over maxID bytes: the key
// is then empty). A maxID of zero or less sets no limit.
//
// The work is bounded for hostile input: the white space around the id is trimmed first (one linear pass, a
// substring, no allocation); a trimmed id longer than maxShrink times maxID cannot lower to a key within the limit
// and is refused without being lowered; only an id that passes this is lowered, and its key is counted exactly.
func KeyWithin(norm Normalization, id string, maxID int) (string, bool, bool) {
	if norm != NormalizeTrimLower || isNormalizedASCII(id) {
		if maxID > 0 && len(id) > maxID {
			return "", true, true
		}

		return id, true, false
	}

	if !utf8.ValidString(id) {
		return "", false, false
	}

	trimmed := strings.TrimSpace(id)
	if maxID > 0 && len(trimmed) > maxShrink*maxID && maxID <= math.MaxInt/maxShrink {
		return "", true, true
	}

	key := strings.ToLower(trimmed)

	if maxID > 0 && len(key) > maxID {
		return "", true, true
	}

	return key, true, false
}

// isNormalizedASCII reports an id that the trimming and lowering leaves as it is and that is valid UTF-8: ASCII only,
// no upper case letter, no space around it. One pass, no copy.
func isNormalizedASCII(id string) bool {
	if id == "" {
		return true
	}

	if isASCIISpace(id[0]) || isASCIISpace(id[len(id)-1]) {
		return false
	}

	for i := range len(id) {
		if c := id[i]; c >= utf8.RuneSelf || 'A' <= c && c <= 'Z' {
			return false
		}
	}

	return true
}

// isASCIISpace is the ASCII part of [unicode.IsSpace], which [strings.TrimSpace] trims.
func isASCIISpace(c byte) bool {
	return c == ' ' || '\t' <= c && c <= '\r'
}

// normalize returns the key of an id, see [KeyWithin]; tooLong is true for a key over maxID bytes.
func (s *segState) normalize(id string, maxID int) (string, Reason, bool) {
	key, ok, tooLong := KeyWithin(s.opts.Normalize, id, maxID)

	switch {
	case tooLong:
		return "", ReasonNone, true
	case !ok || key == "" && id != "": // an id that trims to nothing names no member: the store is not asked for ""
		return "", ReasonInvalid, false
	}

	return key, ReasonNone, false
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
		maxOver: opts.MaxOverdue, now: opts.Now, gate: opts.Gate,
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
// provider (nil keeps it), so that a changed segment is asked the way its new definition says. A new provider
// that has counted fewer reconnects than the one it replaces (see [segment.ReconnectReporter]) counts from there.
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
			rebaseReconnects(next, inner)
		}

		r.states.Store(&next)
	}, nil
}

// rebaseReconnects lowers the count of reconnects that each segment has seen to the count of inner, when inner has
// fewer: a provider that counts from the start again would otherwise open no early probe until it had passed the count
// of the one it replaces. The count is lowered nowhere else, and it is never raised here, so that a reconnect that no
// breaker has seen yet still lets its probe through.
func rebaseReconnects(states map[string]*segState, inner segment.Provider) {
	reporter := inner.Capabilities().Reconnect
	if reporter == nil {
		return
	}

	for _, sst := range states {
		sst.mu.Lock()
		// read under the lock of the segment: a count read before it could be older than one a lookup has just stored,
		// and writing it back would let a second early probe through for the same reconnect
		sst.recovered = min(sst.recovered, reporter.Reconnects().Succeeded)
		sst.mu.Unlock()
	}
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

func (a *segAcc) mark(reason Reason) {
	if a.reason == ReasonNone {
		a.reason = reason
	}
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
		if existsErr != nil {
			return fmt.Errorf("check existence: %w", existsErr)
		}

		return nil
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

// SetUnsupportedFormat marks whether a segment's metadata specifies an unsupported format. When turned on, cached
// answers and any held set are dropped, in-flight calls are detached, and lookups answer Unknown with
// [ReasonUnsupportedFormat] without calling the store or tripping the breaker.
func (r *Resolver) SetUnsupportedFormat(name string, unsupported bool) {
	sst := (*r.states.Load())[name]
	if sst == nil {
		return
	}

	sst.mu.Lock()
	defer sst.mu.Unlock()

	prev := sst.unsupported.Swap(unsupported)
	if unsupported {
		if sst.cache != nil {
			sst.cache.Clear()
		}

		sst.dropHeld()

		if !prev {
			sst.epoch.Add(1)
			sst.flights = make(map[string]*flight)
			sst.notLoadedUntil = time.Time{}
		}

		return
	}

	if prev {
		sst.holdDue = time.Time{}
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
	ctx context.Context, pend []pending, now time.Time, obs *CallObservation, accs *segAccs, line *gateLine,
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

		if joinFlight(pnd, obs, acc) {
			continue
		}

		handled, refused := r.skip(pnd, now, obs, acc)
		if handled {
			if refused != nil && refusal == nil {
				refusal = refused
			}

			continue
		}

		// the registration takes one place, for its one call, and only with a lookup that the call will send
		var gate *Gate
		if shared == nil {
			gate = r.gate
		}

		ok, gen, full := r.allowed(ctx, sst, gate, &decided, now)
		if full {
			refusal = r.refuseCapped(ctx, sst, now, obs, acc, refusal, line)

			sst.mu.Unlock()

			continue
		}

		if !ok {
			sst.mu.Unlock()

			obs.ShortCircuited++

			acc.mark(ReasonCircuitOpen)

			refusal = ErrCircuitOpen

			continue
		}

		if shared == nil {
			shared = newCall(ctx, r.timeout, DefaultWaitGrace)
			shared.gate = r.gate
		}

		openFlight(pnd, shared, gen, obs, acc)
	}

	if shared != nil && r.gate != nil {
		// never over a line of refusals of this registration: those are of the same instant
		*line = max(*line, r.gate.started(now))
	}

	return shared, refusal
}

// joinFlight joins pnd to the running call for its id, when there is one. It is called with the lock of the segment
// held and releases it when it joined.
func joinFlight(pnd *pending, obs *CallObservation, acc *segAcc) bool {
	sst := pnd.sst
	flt := sst.flights[pnd.key]

	// a flight whose wait deadline passed without an answer is not joined: it is detached, so that a retry makes a
	// call of its own (the breaker and the overdue bound decide whether it may); the old call, when it returns,
	// settles only itself
	if flt != nil && !isDone(flt) && flt.call.waitCtx.Err() != nil {
		delete(sst.flights, pnd.key)

		flt = nil
	}

	if flt == nil {
		return false
	}

	sst.joined.Add(1)
	sst.mu.Unlock()

	pnd.flt = flt
	obs.Coalesced++
	acc.coalesced++

	return true
}

// openFlight makes pnd the leader of a new flight of the call. It is called with the lock of the segment held and
// releases it.
func openFlight(pnd *pending, shared *call, gen uint64, obs *CallObservation, acc *segAcc) {
	sst := pnd.sst
	flt := &flight{done: make(chan struct{}), call: shared, epoch: sst.epoch.Load()}
	sst.flights[pnd.key] = flt
	sst.mu.Unlock()

	pnd.flt, pnd.leader, pnd.gen = flt, true, gen
	obs.Misses++
	acc.misses++
}

// refuseCapped answers a lookup that needs a call while every place of the connection is taken: it is not sent. The
// breaker of its segment only says whether it refuses, so that no probe is spent on a call that does not happen. A
// refusal of the cap counts for no breaker. It returns what the registration has refused so far: an open breaker wins
// over the cap.
func (r *Resolver) refuseCapped(
	ctx context.Context, sst *segState, now time.Time, obs *CallObservation, acc *segAcc, refusal error,
	line *gateLine,
) error {
	obs.ShortCircuited++

	if sst.brk != nil {
		if refused, ok := sst.brk.WouldRefuse(now); ok {
			noteRefusal(ctx, refused)
			acc.mark(ReasonCircuitOpen)

			return ErrCircuitOpen
		}
	}

	noteCapped(ctx, r.gate)

	*line = max(*line, r.gate.refused(now))

	acc.mark(ReasonConcurrencyLimit)

	if refusal != nil {
		return refusal
	}

	return ErrOverLimit
}

// lineContext is the context that a line is written with, see [Options.LineContext].
func (r *Resolver) lineContext(ctx context.Context) context.Context {
	if r.opts.LineContext == nil {
		return ctx
	}

	return r.opts.LineContext(ctx)
}

// guarded runs work, which tells the observer and may write a line, under a recover whose record goes to the logger
// of the lines. LineContext is asked under a recover of its own: when it panics, work runs all the same and the record
// goes to the logger of ctx.
func (r *Resolver) guarded(ctx context.Context, name string, work func()) {
	// work has its own recover, so an error here is a panic of LineContext, before work ran
	err := panicguard.Call(ctx, "segment line context", func() { panicguard.Run(r.lineContext(ctx), name, work) })
	if err != nil {
		panicguard.Run(ctx, name, work)
	}
}

// skip handles the lookups that need no call: an unsupported format, an answer that the cache has since the first look,
// a segment found not loaded recently, and too many calls overdue. It is called with the lock of the segment held and
// releases it when it handled the lookup. It returns what it refused, if anything.
func (r *Resolver) skip(pnd *pending, now time.Time, obs *CallObservation, acc *segAcc) (bool, error) {
	sst := pnd.sst

	if sst.unsupported.Load() {
		sst.mu.Unlock()
		acc.mark(ReasonUnsupportedFormat)

		return true, nil
	}

	state, ok := sst.answer(pnd.key, now)
	if ok {
		sst.mu.Unlock()

		pnd.hit, pnd.state = true, state
		obs.Hits++
		acc.hits++

		return true, nil
	}

	if now.Before(sst.notLoadedUntil) {
		sst.mu.Unlock()
		sst.notLoadedSkips.Add(1)

		obs.NotLoaded++
		pnd.absent = sst.opts.Missing.Effective() == segment.MissingUnknown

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

func newCall(ctx context.Context, timeout, grace time.Duration) *call {
	base := context.WithoutCancel(ctx)
	callCtx, callCancel := segment.WithBudget(base, timeout)
	deadline, _ := callCtx.Deadline()
	waitCtx, waitCancel := context.WithDeadline(base, deadline.Add(grace))

	return &call{
		ctx:     callCtx,
		waitCtx: waitCtx,
		cancel: func() {
			callCancel()
			waitCancel()
		},
	}
}

// allowed asks the breaker of the segment once for each call: a probe is one permission for the whole call. With a
// gate, the registration has no place yet: the breaker is asked only while one is free, and its yes takes it. It
// returns the breaker's yes or no, the generation to report the result with, and whether no place was
// free, in which case the breaker was not asked.
func (r *Resolver) allowed(
	ctx context.Context, sst *segState, gate *Gate, decided *[]decision, now time.Time,
) (bool, uint64, bool) {
	var (
		ok      bool
		gen     uint64
		refused breaker.Refusal
		change  breaker.Transition
	)

	for _, made := range *decided {
		if made.sst == sst {
			if !made.ok {
				noteRefusal(ctx, made.refused)
			}

			return made.ok, made.gen, false
		}
	}

	if sst.brk != nil {
		r.reviveBreaker(sst) // it asks the store: under sst.mu, not under the lock of the gate
	}

	free := gate.enter(func() bool {
		if sst.brk == nil {
			ok = true
		} else {
			ok, gen, change = sst.brk.Allow(now, &refused)
		}

		return ok
	})
	if !free {
		return false, 0, true
	}

	if sst.brk == nil {
		return ok, gen, false
	}

	// a panic of the observer or of LineContext must not unwind the registration: it holds the lock of the segment and
	// a place of the gate. The only change here lets a probe through, which has no line.
	if change.Changed {
		r.guarded(ctx, "segment breaker observer", func() { r.emit(ctx, sst, change) })
	}

	if !ok {
		noteRefusal(ctx, refused)
	}

	*decided = append(*decided, decision{sst: sst, ok: ok, gen: gen, refused: refused})

	return ok, gen, false
}

// reviveBreaker lets an open breaker probe at once when the store has opened its lost connection again since the
// breaker last looked while open: the reconnect succeeded on a real answer of the store, so waiting for the cool-down
// would only keep clients from a store that answers. The breaker stays open until the probe succeeds; a store that is
// down opens no connection, so a real outage changes nothing. A recovery that is older than the breaker lets one
// probe through early, once: the probe is what the breaker sends at the end of the cool-down anyway. Only a count
// above the one seen before is a recovery; an equal or lower reading changes nothing. The caller holds sst.mu.
func (r *Resolver) reviveBreaker(sst *segState) {
	if state, _ := sst.brk.Snapshot(); state != breaker.Open {
		return
	}

	reporter := r.store().Capabilities().Reconnect
	if reporter == nil {
		return
	}

	if done := reporter.Reconnects().Succeeded; done > sst.recovered {
		sst.recovered = done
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

// emit tells the observer of a change of state of a breaker, and writes the line of an opening and of a closing to
// the logger of ctx. A failed probe writes none: the outage that opened the breaker goes on.
func (r *Resolver) emit(ctx context.Context, sst *segState, change breaker.Transition) {
	if !change.Changed {
		return
	}

	if r.observer != nil {
		r.observer.ObserveBreaker(BreakerEvent{Segment: sst.name, From: change.From, To: change.To})
	}

	opened := change.From == breaker.Closed && change.To == breaker.Open
	if !opened && change.To != breaker.Closed {
		return
	}

	ctx = r.lineContext(ctx)

	switch {
	case opened:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
			"the circuit breaker of a segment opened: its lookups are not sent to the store and follow the onError "+
				"of the segment",
			slog.String("segment", sst.name), slog.String("connection", r.opts.Connection),
			slog.String("cause", causeName(change.Cause.TimedOut)),
			slog.Int("consecutive_failures", change.Cause.Failures),
			slog.Duration("cooldown", sst.opts.BreakerCooldown))
	case change.To == breaker.Closed:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo,
			"the circuit breaker of a segment closed: the store answers its lookups again",
			slog.String("segment", sst.name), slog.String("connection", r.opts.Connection),
			slog.Duration("open_for", change.OpenFor))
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

// refuse counts a lookup that is not sent to the store and gives its state. An id that names no member (invalid) and an
// id over the limit are answers, not store failures: the writer refuses both, so neither can ever be stored.
func refuse(obs *CallObservation, acc *segAcc, reason Reason) segment.State {
	if reason == ReasonInvalid {
		obs.Invalid++
	} else {
		obs.Oversized++
	}

	acc.mark(reason)

	return segment.NotMember
}

// refuseOversized answers a lookup whose id is over the limit: not a member, counted, and, when the line about it is
// due, added to lines. It writes nothing: the admission lock is held.
func refuseOversized(
	sst *segState, obs *CallObservation, acc *segAcc, length int, lines *admitLines,
) segment.State {
	if sst.oversize.Due() {
		lines.oversized = append(lines.oversized, oversizedID{sst: sst, length: length})
	}

	return refuse(obs, acc, ReasonOversized)
}

// prepare admits the lookups (see admitted) and then writes the lines that they made due: with the admission given
// back, so that a stuck log handler does not hold up Shutdown.
func (r *Resolver) prepare(
	ctx context.Context, lookups []segment.Lookup, now time.Time, obs *CallObservation, accs *segAccs,
) ([]pending, error, error) {
	var lines admitLines

	pend, refusal, err := r.admitted(ctx, lookups, now, obs, accs, &lines)

	// after the locks of the admission, of the segments and of the gate, and after the call is on its way
	if lines.gate != gateSilent {
		r.gate.tell(ctx, r.lineContext)
	}

	for _, over := range lines.oversized {
		panicguard.Run(ctx, "segment oversized id line", func() {
			to := r.lineContext(ctx)
			over.sst.oversize.Write(to, logctx.From(to), over.sst.name, over.length, r.maxID)
		})
	}

	return pend, refusal, err
}

// admitted answers every lookup the cache knows, drops the oversized ones, registers the misses with the flights and
// the ones that the breaker allows and starts the shared call. It runs under the admission lock, so a call that is
// started is waited for by Shutdown, and returns [ErrClosed] once Shutdown has started. The unlock is deferred: a log
// handler that panics on a line written in here leaves no lock held.
func (r *Resolver) admitted(
	ctx context.Context, lookups []segment.Lookup, now time.Time, obs *CallObservation, accs *segAccs,
	lines *admitLines,
) ([]pending, error, error) {
	r.admit.RLock()
	defer r.admit.RUnlock()

	if r.closed {
		return nil, nil, ErrClosed
	}

	// the misses are at most the lookups: the slice is made once, at the first miss, and never grows
	var pend []pending

	for i := range lookups {
		sst, key, miss := r.prepareLookup(&lookups[i], now, obs, accs, lines)
		if !miss {
			continue
		}

		if pend == nil {
			pend = make([]pending, 0, len(lookups)-i)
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

	shared, refusal := r.register(ctx, pend, now, obs, accs, &lines.gate)
	if shared != nil {
		obs.StoreCalls = 1 // the only call to the store that this caller makes: one batch for all its misses

		r.start(shared, pend)
	}

	for i := range pend {
		if pend[i].hit {
			lookups[pend[i].idx].State = pend[i].state
		}

		if pend[i].absent {
			lookups[pend[i].idx].Absent = true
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

func (r *Resolver) prepareLookup(
	lookup *segment.Lookup, now time.Time, obs *CallObservation, accs *segAccs, lines *admitLines,
) (*segState, string, bool) {
	sst := r.state(lookup.Segment)
	acc := accs.of(lookup.Segment)
	acc.lookups++

	// the answer of this call only: a Lookup that is reused starts with nothing from the call before
	lookup.State = segment.Unknown
	lookup.Absent = false

	if sst.unsupported.Load() {
		acc.mark(ReasonUnsupportedFormat)

		return nil, "", false
	}

	key, reason, tooLong := sst.normalize(lookup.ID, r.maxID)
	if tooLong {
		lookup.State = refuseOversized(sst, obs, acc, len(lookup.ID), lines)

		return nil, "", false
	}

	if reason != ReasonNone {
		lookup.State = refuse(obs, acc, reason)

		return nil, "", false
	}

	state, answered := sst.answer(key, now)
	if answered {
		lookup.State = state
		obs.Hits++
		acc.hits++

		return nil, "", false
	}

	return sst, key, true
}
