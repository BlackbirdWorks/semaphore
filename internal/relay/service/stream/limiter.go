package stream

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// The kinds of change stream.
const (
	TransportSSE Transport = iota
	TransportWebsocket
)

// transports is the number of kinds of change stream.
const transports = 2

// The reasons of a refusal.
const (
	// ReasonCap is a refusal because the replica has as many open streams as its cap.
	ReasonCap Reason = iota
	// ReasonDraining is a refusal because the replica is shutting down and does not take new streams.
	ReasonDraining
	// ReasonKeyCap is a refusal because the API key of the stream already holds as many streams as one key may.
	ReasonKeyCap
	// ReasonAnonymousCap is a refusal because the callers without a key already hold as many streams as they may
	// together.
	ReasonAnonymousCap
)

// reasons is the number of reasons of a refusal.
const reasons = 4

const (
	// callerUnscoped counts against the cap of the replica only (no per-caller limit applies).
	callerUnscoped callerKind = iota
	callerKeyed
	callerAnonymous
)

// refusalLogEvery is the shortest time between two lines in the log about refused streams.
const refusalLogEvery = time.Minute

// Transport is the kind of a change stream, the only label of the stream metrics next to the reason of a refusal.
type Transport uint8

// Reason is why a stream was refused.
type Reason uint8

// slotKey is the context key of [WithSlot].
type slotKey struct{}

// callerKind tells which share of the cap a stream counts against.
type callerKind uint8

// Caller is who asks for a stream, for the share of the cap that one caller may hold. The zero value is a caller with
// no share of its own: only the cap of the replica applies (use it when the relay has no API keys).
type Caller struct {
	key  string
	kind callerKind
}

// logPace holds back a line of the log so that it comes once a minute at most, whatever the number of events: it counts
// the events and says, for each one, whether the line is due and how many events the line stands for. It takes no lock
// and allocates nothing. The zero value is ready.
type logPace struct {
	// logged is the time of the last line, in elapsed nanoseconds from the base of the owner, plus one (zero is no line
	// yet); unlogged counts the events since.
	logged   atomic.Int64
	unlogged atomic.Uint64
}

// Limiter caps the open change streams of a replica and tells the clients when to come back. A stream takes a slot
// ([Limiter.Acquire]) for as long as it is open and gives it back ([Slot.Release]); a refusal reads and writes atomics
// only: it takes no lock and allocates nothing. The zero value is not usable, build it with [NewLimiter].
type Limiter struct {
	// base is the elapsed time at which the limiter was made: the pace of the line counts from it.
	base time.Time
	// held counts the open streams of each key by its hash; a key with no stream is not in the map. Guarded by mu.
	held   map[uint64]int64
	jitter func() float64
	log    *slog.Logger
	// slots are the open streams that [Limiter.Drain] can close.
	slots map[*Slot]struct{}
	// retryAfter holds the values of the Retry-After header, by number of seconds: built once, shared by the refusals.
	retryAfter [][]string
	refused    [transports][reasons]atomic.Uint64
	// refusals is the pace of the line about refusals.
	refusals logPace
	// stale counts, by transport, the change events that a client did not get because it already had a newer one (see
	// [Limiter.Stats]).
	stale [transports]atomic.Uint64
	open  [transports]atomic.Int64
	// perKey is the most streams that one key may hold, anonymous the most that all the callers without a key together
	// may hold; zero is no limit.
	perKey int64
	total  atomic.Int64
	max    int64
	// startWriteErrors counts the SSE streams whose first frame could not be written.
	startWriteErrors atomic.Uint64
	anonymous        int64
	// resumeStateErrors counts the resumed streams whose state could not be read (see [WithLimiter]).
	resumeStateErrors atomic.Uint64
	// anonymousHeld counts the open streams of the callers without a key. Guarded by mu.
	anonymousHeld int64
	hasher        keyHasher
	reconnectMin  time.Duration
	reconnectMax  time.Duration
	mu            sync.Mutex
	draining      atomic.Bool
}

// Slot is the place of one open stream. Give it back with [Slot.Release]: it is idempotent.
type Slot struct {
	limiter *Limiter
	cancel  context.CancelFunc
	// keyID is the hash of the key of a keyed caller.
	keyID     uint64
	mu        sync.Mutex
	transport Transport
	kind      callerKind
	released  bool
	closed    bool
}

// Stats are the counts that the metrics read.
type Stats struct {
	// Open are the open streams by transport, in the order of [Transport].
	Open [transports]int64
	// Refused are the refusals by transport and reason, in the order of [Transport] and [Reason].
	Refused [transports][reasons]uint64
	// Max is the cap, zero for none.
	Max int64
	// MaxPerKey is the most streams one API key may hold, MaxAnonymous the most the callers without a key may hold
	// together; zero for no limit.
	MaxPerKey, MaxAnonymous int64
	// Keys is the number of API keys that hold a stream now, Anonymous the streams of callers without a key. Both are
	// zero when every stream is closed.
	Keys, Anonymous int64
	// Stale are the change events that were not written to a client, by transport in the order of [Transport]: the client
	// already had a newer state (it connected at one, or was told of one), or a newer event took the place of the one
	// that waited for it. A client always ends on the newest state; this counts the events it skipped.
	Stale [transports]uint64
	// Registered are the clients that an event published now reaches, by transport in the order of [Transport]. The
	// limiter does not count them (a stream holds a slot before it is registered, and the slot is its own count): the
	// owner of the services fills it in, see corehttp.Streams.Stats.
	Registered [transports]int64
	// ResumeStateErrors are the resumed SSE streams whose flag set state could not be read: they connected and got no
	// catch-up.
	ResumeStateErrors uint64
	// StartWriteErrors are the SSE streams that ended because their first frame could not be written.
	StartWriteErrors uint64
}

// String is the label of the transport.
func (t Transport) String() string {
	if t == TransportWebsocket {
		return "websocket"
	}

	return "sse"
}

// String is the label of the reason.
func (r Reason) String() string {
	switch r {
	case ReasonDraining:
		return "draining"
	case ReasonKeyCap:
		return "key_cap"
	case ReasonAnonymousCap:
		return "anonymous_cap"
	case ReasonCap:
	}

	return "cap"
}

// KeyedCaller is a caller that proved the API key. The limiter keeps a keyed hash of the key, never the key.
func KeyedCaller(key string) Caller { return Caller{kind: callerKeyed, key: key} }

// AnonymousCaller is a caller without a key: all of them share one limit.
func AnonymousCaller() Caller { return Caller{kind: callerAnonymous} }

// note counts an event at the given elapsed time (since a base that the owner keeps: a step of the system clock must
// not hold the line back). When the last line is at least [refusalLogEvery] old, it returns true and the number of
// events since that line (this one included): the caller writes the line.
func (p *logPace) note(elapsed time.Duration) (uint64, bool) {
	p.unlogged.Add(1)

	now := int64(elapsed) + 1

	last := p.logged.Load()
	if last != 0 && now-last < int64(refusalLogEvery) || !p.logged.CompareAndSwap(last, now) {
		return 0, false
	}

	return p.unlogged.Swap(0), true
}

// NewLimiter returns the limiter that the options describe: [WithMaxStreams], [WithReconnectWindow], [WithJitter]
// and [WithLogger].
func NewLimiter(opts ...Option) *Limiter {
	cfg := newOptions(opts...)

	limiter := &Limiter{
		max: int64(
			cfg.maxStreams,
		),
		jitter:       cfg.jitter,
		base:         clock.Mono(),
		log:          cfg.log,
		slots:        map[*Slot]struct{}{},
		perKey:       int64(cfg.perKeyLimit()),
		anonymous:    int64(cfg.anonymousLimit()),
		held:         map[uint64]int64{},
		hasher:       newKeyHasher(),
		reconnectMin: cfg.reconnectMin,
		reconnectMax: cfg.reconnectMax,
	}

	// the largest Retry-After is the window rounded up; a refusal says one second at least
	seconds := max(int(cfg.reconnectMax.Round(time.Second)/time.Second), 1)
	if cfg.reconnectMax > time.Duration(seconds)*time.Second {
		seconds++
	}

	limiter.retryAfter = make([][]string, seconds+1)
	for i := 1; i <= seconds; i++ {
		limiter.retryAfter[i] = []string{strconv.Itoa(i)}
	}

	return limiter
}

// Acquire takes a slot for a stream of the transport, or says why it can not: the replica is draining, or it has as
// many open streams as its cap. ctx is the request, for the log. The count is exact: the cap is checked and the slot is
// taken under one lock, so that N+1 streams that ask together never get more than N slots.
func (l *Limiter) Acquire(ctx context.Context, transport Transport) (*Slot, Reason, bool) {
	return l.AcquireFor(ctx, transport, Caller{})
}

// AcquireFor is [Limiter.Acquire] for a caller: next to the cap of the replica, one key may hold [WithMaxStreamsPerKey]
// streams and the callers without a key [WithMaxAnonymousStreams] together, so that one caller can not take every
// slot. The cap of the replica is checked first: a refusal says which limit it is.
func (l *Limiter) AcquireFor(ctx context.Context, transport Transport, caller Caller) (*Slot, Reason, bool) {
	// the cheap refusals first: they read atomics only, take no lock and allocate nothing; the answer is decided
	// again under the lock below, so a stale read here only sends a stream on to the exact check
	if l.draining.Load() {
		l.refuse(ctx, transport, ReasonDraining)

		return nil, ReasonDraining, false
	}

	if l.max > 0 && l.total.Load() >= l.max {
		l.refuse(ctx, transport, ReasonCap)

		return nil, ReasonCap, false
	}

	slot := &Slot{limiter: l, transport: transport, kind: caller.kind}
	if caller.kind == callerKeyed {
		slot.keyID = l.hasher.id(caller.key)
	}

	// the draining flag, the cap and the registration are one critical section, under the lock that the drain takes
	// its snapshot with: a stream is either refused or in the snapshot, and the count never passes the cap
	l.mu.Lock()

	switch {
	case l.draining.Load():
		l.mu.Unlock()
		l.refuse(ctx, transport, ReasonDraining)

		return nil, ReasonDraining, false
	case l.max > 0 && l.total.Load() >= l.max:
		l.mu.Unlock()
		l.refuse(ctx, transport, ReasonCap)

		return nil, ReasonCap, false
	}

	if reason, over := l.overShare(slot); over {
		l.mu.Unlock()
		l.refuse(ctx, transport, reason)

		return nil, reason, false
	}

	l.slots[slot] = struct{}{}
	l.total.Add(1)

	switch slot.kind {
	case callerKeyed:
		l.held[slot.keyID]++
	case callerAnonymous:
		l.anonymousHeld++
	case callerUnscoped:
	}
	l.mu.Unlock()

	l.open[transport].Add(1)

	return slot, 0, true
}

// WithSlot returns ctx with the slot of the stream it serves, for [SlotFrom].
func WithSlot(ctx context.Context, slot *Slot) context.Context {
	return context.WithValue(ctx, slotKey{}, slot)
}

// SlotFrom returns the slot of the stream of ctx, nil when it has none. A handler releases it before it returns for a
// connection that only waits for its client to close, which is not an open stream.
func SlotFrom(ctx context.Context) *Slot {
	slot, ok := ctx.Value(slotKey{}).(*Slot)
	if !ok {
		return nil
	}

	return slot
}

// Bind gives the slot the function that ends its stream: [Limiter.Drain] calls it. When the slot was closed before the
// bind, it is called at once.
func (s *Slot) Bind(cancel context.CancelFunc) {
	s.mu.Lock()
	s.cancel = cancel
	closed := s.closed
	s.mu.Unlock()

	if closed {
		cancel()
	}
}

// Release gives the slot back, and ends the stream if it is open. It is safe to call more than once, from any
// goroutine; only the first call counts.
func (s *Slot) Release() {
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()

		return
	}

	s.released = true
	cancel := s.cancel
	s.mu.Unlock()

	limiter := s.limiter

	limiter.mu.Lock()
	delete(limiter.slots, s)
	limiter.total.Add(-1)

	switch s.kind {
	case callerKeyed:
		limiter.held[s.keyID]--

		if limiter.held[s.keyID] <= 0 {
			delete(limiter.held, s.keyID)
		}
	case callerAnonymous:
		limiter.anonymousHeld--
	case callerUnscoped:
	}
	limiter.mu.Unlock()

	limiter.open[s.transport].Add(-1)

	if cancel != nil {
		cancel()
	}
}

// close ends the stream of the slot, and keeps the slot until its handler releases it.
func (s *Slot) close() {
	s.mu.Lock()
	s.closed = true
	cancel := s.cancel
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
}

// RetryAfter is the Retry-After header value of a refusal: a delay within the reconnect window rounded up to whole
// seconds, so it can pass the upper bound by less than a second (one second when the window is off), drawn from the
// jitter source. The slice is shared, a caller must not change it.
func (l *Limiter) RetryAfter() []string {
	seconds := (l.reconnectDelay() + time.Second - 1) / time.Second

	return l.retryAfter[min(max(int(seconds), 1), len(l.retryAfter)-1)]
}

// Stats returns the counts now; a nil limiter (no stream is served) counts nothing.
func (l *Limiter) Stats() Stats {
	var out Stats
	if l == nil {
		return out
	}

	out.Max = l.max
	out.MaxPerKey, out.MaxAnonymous = l.perKey, l.anonymous

	l.mu.Lock()
	out.Keys, out.Anonymous = int64(len(l.held)), l.anonymousHeld
	l.mu.Unlock()
	out.ResumeStateErrors = l.resumeStateErrors.Load()
	out.StartWriteErrors = l.startWriteErrors.Load()

	for t := range transports {
		out.Open[t] = l.open[t].Load()
		out.Stale[t] = l.stale[t].Load()

		for r := range reasons {
			out.Refused[t][r] = l.refused[t][r].Load()
		}
	}

	return out
}

// Open is the number of open streams.
func (l *Limiter) Open() int { return int(l.total.Load()) }

// Drain makes the replica refuse new streams and ends the open ones one by one, spread over the window: each stream
// gets a moment within it from the jitter source, so that the clients reconnect to other replicas over the window and
// not at the same instant. wait is the wait of the shutdown (it returns an error when its context ends); the waits add
// up to the window. A window of zero or less ends no stream: the streams close with the server. It returns when the
// window is over or ctx ended; a stream that is still open then is closed with the server. A nil limiter (no stream
// is served) has no stream to end and waits the window all the same.
func (l *Limiter) Drain(
	ctx context.Context,
	window time.Duration,
	wait func(context.Context, time.Duration) error,
) error {
	if l != nil {
		l.draining.Store(true)
	}

	if window <= 0 {
		return nil
	}

	// no stream is served: nothing to close, but the window is the drain delay of the relay and is waited all the same
	if l == nil {
		err := wait(ctx, window)
		if err != nil {
			return fmt.Errorf("drain the streams: %w", err)
		}

		return nil
	}

	type scheduled struct {
		slot *Slot
		at   time.Duration
	}

	l.mu.Lock()
	order := make([]scheduled, 0, len(l.slots))

	for slot := range l.slots {
		order = append(order, scheduled{slot: slot, at: time.Duration(min(max(l.jitter(), 0), 1) * float64(window))})
	}
	l.mu.Unlock()

	slices.SortFunc(order, func(a, b scheduled) int { return cmp.Compare(a.at, b.at) })

	var elapsed time.Duration

	for _, next := range order {
		err := wait(ctx, next.at-elapsed)
		if err != nil {
			return fmt.Errorf("drain the streams: %w", err)
		}

		elapsed = next.at

		next.slot.close()
	}

	err := wait(ctx, window-elapsed)
	if err != nil {
		return fmt.Errorf("drain the streams: %w", err)
	}

	return nil
}

// overShare says if the caller of the slot already holds its share. The caller holds l.mu.
func (l *Limiter) overShare(slot *Slot) (Reason, bool) {
	switch slot.kind {
	case callerKeyed:
		return ReasonKeyCap, l.perKey > 0 && l.held[slot.keyID] >= l.perKey
	case callerAnonymous:
		return ReasonAnonymousCap, l.anonymous > 0 && l.anonymousHeld >= l.anonymous
	case callerUnscoped:
	}

	return 0, false
}

// addStale counts events that a client of the transport did not get because a newer one was. A nil limiter counts
// nothing.
func (l *Limiter) addStale(transport Transport, count uint64) {
	if l != nil && count > 0 {
		l.stale[transport].Add(count)
	}
}

// refuse counts a refusal and writes the line of the log when the last one is old enough.
func (l *Limiter) refuse(ctx context.Context, transport Transport, reason Reason) {
	l.refused[transport][reason].Add(1)

	count, due := l.refusals.note(clock.Mono().Sub(l.base))
	if !due {
		return
	}

	l.log.LogAttrs(ctx, slog.LevelWarn,
		"change streams refused: the client is told to come back later (one line per minute at most)",
		slog.String("reason", reason.String()), slog.Uint64("refused", count),
		slog.Int64("open", l.total.Load()), slog.Int64("cap", l.max),
		slog.Int64("capPerKey", l.perKey), slog.Int64("capAnonymous", l.anonymous))
}

// reconnectDelay is a delay within the reconnect window.
func (l *Limiter) reconnectDelay() time.Duration {
	return reconnectDelay(l.reconnectMin, l.reconnectMax, l.jitter)
}
