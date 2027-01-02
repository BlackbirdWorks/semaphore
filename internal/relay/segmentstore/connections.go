package segmentstore

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// DefaultRetryInterval is how often a connection that is needed and not connected is dialled again.
const DefaultRetryInterval = time.Second

var (
	// errDialRunning is the answer of an attempt that finds the dialer call of the previous attempt still running.
	errDialRunning = errors.New("the previous dialer call has not returned")
	errNoExistence = errors.New("the segment store cannot tell whether a segment is loaded")
	// ErrNotConnected is the error of a lookup on a connection that is not connected yet: the lookups stay Unknown
	// and the segments answer STORE_ERROR until the connection is up.
	ErrNotConnected = errors.New("the segment store is not connected")
	// ErrUnknownConnection is returned by Bind for a name that is not a connection of the bootstrap file.
	ErrUnknownConnection = errors.New("not a connection of the bootstrap file")
	// ErrCannotServe is returned by Bind for a connection whose kind cannot serve segments.
	ErrCannotServe = errors.New("the connection cannot serve segments")
	// ErrUnavailable is wrapped by the error of a dial that did not end within its bound: the store did not answer in
	// time, like a store that cannot be reached.
	ErrUnavailable = errors.New("segment store unavailable")
)

// The binding states every capability that a store of a connection can have: the compiler checks that it has each.
var (
	_ segment.Provider       = (*lazyBinding)(nil)
	_ segment.SnapshotSource = (*lazyBinding)(nil)
	_ segment.Versioner      = (*lazyBinding)(nil)
	_ segment.Sizer          = (*lazyBinding)(nil)
	_ segment.MetaWatcher    = (*lazyBinding)(nil)
	_ segment.Initializer    = (*lazyBinding)(nil)

	_ segment.Existencer         = (*lazyBinding)(nil)
	_ segment.AtomicExistencer   = (*lazyBinding)(nil)
	_ segment.AcceleratorChecker = (*lazyBinding)(nil)
)

// Handle is a connected store: the client of one connection, shared by every generation. It binds the definitions of
// a generation to a provider that reads through the client; closing the provider of a generation never closes it.
type Handle interface {
	// Bind returns the binding of the definitions, with a missing key read as each definition says.
	Bind(defs []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error)
	// Close closes the client.
	Close() error
}

// Dialer connects one connection. It must honour the context.
type Dialer func(ctx context.Context) (Handle, error)

// Options configure [Connections].
type Options struct {
	Tracing *tracing.Providers
	Logger  *slog.Logger
	Dialers map[string]Dialer
	Timer   func(time.Duration) <-chan time.Time
	Kinds   Kinds
	// StartDeadline is the start deadline of the relay: the FIRST dial of a connection is cut at it, and its outcome is a
	// failure (the store is then retried like any store that is down, bound only by its connect timeout). Zero is none.
	StartDeadline time.Time
	Secrets       bootstrap.LoadOptions
	RetryInterval time.Duration
}

// ConnectionState is what /info and the metrics tell of one connection.
type ConnectionState struct {
	// Accelerator is the state of the cache in front of the store (DAX for a dynamodb connection): whether one is
	// configured, its state, its last failure and its counters. Nil for a kind that has no such cache. A failing
	// accelerator never makes the relay unready: the flags still serve.
	Accelerator *segment.AcceleratorStatus `json:"accelerator,omitempty"`
	// Reconnects counts the background reconnects of the connection: nil for a kind that has none. It is on the metrics
	// only, never on /info.
	Reconnects *segment.Reconnects `json:"-"`
	// Name is the name in the bootstrap file.
	Name string `json:"name"`
	// Kind is the type of the connection.
	Kind string `json:"kind"`
	// State is "idle" (no segment uses it), "connecting", "connected", "error" (the last dial failed) or "closed"
	// (after Shutdown).
	State string `json:"state"`
	// FirstDialPending is true while the connection is needed, the dial loop runs and its first dial has no outcome
	// yet (neither a client nor an error). The readiness waits for it; it is not part of the JSON.
	FirstDialPending bool `json:"-"`
}

// Connections owns the stores of the process: one client for each connection of the bootstrap file that a valid
// dynamic definition uses, dialled when it is first needed, by the loop of [Connections.Run], and closed by
// [Connections.Shutdown]. A store that is down never stops the relay: its segments answer not a member, STORE_ERROR,
// until it is back. It is a [segmentruntime.Stores] and a [segmentruntime.Binder].
type Connections struct {
	segmentruntime.StoreTable

	conns map[string]*connection
	log   *slog.Logger
	// wake makes Run dial now: a connection that became needed (the first generation binds after Run started) is
	// not left to wait for the next tick, which would answer STORE_ERROR to the first requests of a healthy store.
	wake chan struct{}
	// known is closed once the segment definitions of the first complete read are bound: a connection that is not
	// needed then is one that no segment uses.
	known chan struct{}
	// stopped is closed when Run ends: a lookup that waits for a first dial stops waiting then.
	stopped       chan struct{}
	timer         func(time.Duration) <-chan time.Time
	startDeadline time.Time
	// tracing are the providers of the client spans of a lookup that found no connection (see traceUnreached).
	tracing tracing.Providers
	// dialers are the goroutines of the dialer calls, which may ignore their context (see dialUntil): a call that
	// outlives its dial is closed by its own goroutine, and Shutdown waits for them within its context.
	dialers   ctxwait.Group
	retry     time.Duration
	stopOnce  sync.Once
	knownOnce sync.Once
}

type connection struct {
	// accelerator reads the state of the cache in front of the store, nil for none.
	accelerator func() segment.AcceleratorStatus
	// reconnects reads the counts of the background reconnects, nil for none.
	reconnects func() segment.Reconnects
	owner      *Connections
	dial       Dialer
	handle     atomic.Pointer[handleBox]
	// callStart is when the running dialer call started.
	callStart atomic.Pointer[clock.Mark]
	// gaveUp is closed when a lookup has waited its bound for the first dial: nobody waits for it any more.
	gaveUp    chan struct{}
	initClass func(error) connectcheck.Class
	// first is closed when the first dial of the connection ended, with a client or with an error. A lookup that
	// finds the connection not connected waits for it, and only until it is closed: once the first dial has ended,
	// connected or failed, nobody waits any more.
	first    chan struct{}
	kind     string
	name     string
	endpoint string
	check    storeCheck
	// wait is the bound of the wait for the first dial: the lookupTimeout of the connection.
	wait time.Duration
	// dialBound ends a dial attempt that does not return: timeouts.connect of the connection (see dialBound).
	dialBound  time.Duration
	gaveUpOnce sync.Once
	firstOnce  sync.Once
	closeMu    sync.Mutex
	failed     atomic.Bool
	// stuckLogged is true once the warning for the running dialer call is written.
	stuckLogged atomic.Bool
	dialing     atomic.Bool
	// calling is true while a call of the dialer is running, even one that its attempt gave up on: a dialer that
	// ignores its context is called again only after it returned, so a blackholed store holds one goroutine, not one
	// for each retry.
	calling atomic.Bool
	needed  atomic.Bool
	// metaForUncached is true when the store has a cache of its own (see [Plan.MetaForUncached]).
	metaForUncached bool
	closed          bool
	// eager is true for a connection that says startup: wait: it is needed from the start.
	eager bool
	// gated is true for a connection that says startup: wait (not skip): a failed dial of any class but auth, tls and
	// permission is dialled again until the start timeout.
	gated bool
}

type handleBox struct{ h Handle }

// lazyBinding is the provider of a generation on a connection: it binds the definitions to the client when the
// connection is up, and answers ErrNotConnected before.
type lazyBinding struct {
	conn  *connection
	inner atomic.Pointer[segmentruntime.Binding]
	defs  []segmentruntime.BoundDefinition
	// bindMu makes the first bind of the client the only one: callers that arrive together bind once, and no
	// provider is built and thrown away.
	bindMu sync.Mutex
}

// dialed is the result of a dial that runs apart from the loop.
type dialed struct {
	handle Handle
	err    error
}

// NewConnections describes the connections of the bootstrap file and prepares their dialers. It opens nothing. Nil
// options are the zero [Options].
func NewConnections(cfg *bootstrap.Config, opts *Options) *Connections {
	if opts == nil {
		opts = &Options{}
	}

	out := &Connections{
		StoreTable:    New(cfg, opts.Kinds),
		conns:         map[string]*connection{},
		log:           opts.Logger,
		retry:         opts.RetryInterval,
		wake:          make(chan struct{}, 1),
		stopped:       make(chan struct{}),
		known:         make(chan struct{}),
		timer:         opts.Timer,
		startDeadline: opts.StartDeadline,
	}

	out.log = nilguard.LoggerOrDiscard(out.log)

	if out.retry <= 0 {
		out.retry = DefaultRetryInterval
	}

	env := Env{Tracing: tracingOf(opts.Tracing), Secrets: opts.Secrets, Logger: opts.Logger}
	out.tracing = env.Tracing

	for name := range cfg.Connections {
		conn := cfg.Connections[name]
		kind := conn.Type()

		var plan Plan

		if k, ok := opts.Kinds[kind]; ok {
			env.Connection = name
			plan = k.Plan(&conn, &env)
		}

		dial := opts.Dialers[name]
		if dial == nil {
			dial = plan.Dial
		}

		if dial != nil {
			out.conns[name] = &connection{
				name:   name,
				kind:   kind,
				dial:   dial,
				owner:  out,
				first:  make(chan struct{}),
				gaveUp: make(chan struct{}),
				wait:   orDuration(plan.LookupBound, bootstrap.DefaultLookupTimeout),

				accelerator:     plan.Accelerator,
				reconnects:      plan.Reconnects,
				metaForUncached: plan.MetaForUncached,

				dialBound: orDuration(plan.DialBound, dialkit.DefaultDialBound),
				endpoint:  plan.Endpoint,
				initClass: plan.InitClass,
			}
			out.conns[name].check.done = make(chan struct{})

			// startup: skip is the same as no setting: nothing is dialled until something uses the connection
			if conn.Startup() == bootstrap.StartupWait {
				// the operator asked the start to wait for this store: it is dialled now, whether or not a segment
				// is bound to it yet (the definitions arrive later with the flag files)
				out.conns[name].eager = true
				out.conns[name].gated = true
				out.conns[name].needed.Store(true)
			}
		}
	}

	return out
}

// Bind implements [segmentruntime.Binder]. It marks the connection as needed and returns at once: the lookups
// are answered when the connection is up.
func (c *Connections) Bind(
	connection string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	conn, ok := c.conns[connection]
	if !ok {
		if _, known := c.StoreTable[connection]; known {
			return nil, fmt.Errorf("%q: %w", connection, ErrCannotServe)
		}

		return nil, fmt.Errorf("%q: %w", connection, ErrUnknownConnection)
	}

	// the segments are noted before the connection becomes needed: the first dial, which can fail at once, ends the
	// check, and the line of the check names the segments bound by then
	conn.check.noteBound(defs)

	if !conn.needed.Swap(true) {
		select {
		case c.wake <- struct{}{}:
		default: // a wake-up is already pending
		}
	}

	lazy := &lazyBinding{conn: conn, defs: defs}

	binding := &segmentruntime.Binding{
		Provider: lazy, Versioner: lazy, Source: lazy,
		LookupLayout: c.StoreTable[connection].Capabilities.LookupLayout, // the layout of a definition that names none
	}
	if c.StoreTable[connection].Capabilities.Sizer != nil {
		binding.Sizer = lazy // only a kind that can count a set: the others are looked up one id at a time
	}

	if c.StoreTable[connection].Capabilities.Meta != nil {
		binding.Meta = lazy // only a kind that reads the metadata of the segment writer
	}

	binding.VersionerKeepsState = c.StoreTable[connection].Capabilities.VersionerKeepsState
	binding.MetaForUncached = conn.metaForUncached
	binding.LookupBound = conn.wait

	return binding, nil
}

// DefinitionsKnown says that every segment definition of the first complete read is bound: the start checks of the
// connections that no segment uses end at once instead of at their bound. It is safe to call it again.
func (c *Connections) DefinitionsKnown() {
	c.knownOnce.Do(func() { close(c.known) })
}

// Run dials the connections that are needed and not connected, now and every retry interval, until ctx ends. It is
// owned by the run context of the relay.
func (c *Connections) Run(ctx context.Context) {
	defer c.stopOnce.Do(func() { close(c.stopped) })

	var dials sync.WaitGroup

	// the dials end with the context (see dialUntil): Run leaves nothing behind
	defer dials.Wait()

	cfg := poller.Config{Interval: c.retry, Immediate: true, Wake: c.wake}

	err := poller.Run(ctx, &cfg, func(context.Context) error {
		c.connect(ctx, &dials)

		return nil
	})
	// the end of the context is the normal end of the loop; only a refused schedule is a failure. It cannot happen
	// today (the interval is forced above zero and the backoff is zero), and the caller of Run has no error to
	// return it to: it is logged, so that a later change of the schedule cannot fail silently.
	if poller.Refused(err) {
		c.log.LogAttrs(ctx, slog.LevelError, "the segment store dial loop did not run: no connection is dialled",
			slog.Any("error", err))
	}
}

// States returns the state of each connection that can serve segments, sorted by name.
func (c *Connections) States() []ConnectionState {
	out := make([]ConnectionState, 0, len(c.conns))

	for _, name := range c.names() {
		conn := c.conns[name]
		state := "idle"

		var pending bool

		select {
		case <-conn.first:
		case <-c.stopped: // the loop ended: no dial is coming, so the first dial has no outcome to wait for
		default:
			pending = conn.needed.Load()
		}

		conn.closeMu.Lock()
		closed := conn.closed
		conn.closeMu.Unlock()

		switch {
		case closed:
			state = "closed"
		case conn.handle.Load() != nil:
			state = "connected"
		case conn.failed.Load():
			state = "error"
		case conn.needed.Load():
			state = "connecting"
		}

		entry := ConnectionState{
			Name: name, Kind: conn.kind, State: state, FirstDialPending: pending && state == "connecting",
		}

		if conn.accelerator != nil {
			status := conn.accelerator()
			entry.Accelerator = &status
		}

		if conn.reconnects != nil {
			counts := conn.reconnects()
			entry.Reconnects = &counts
		}

		out = append(out, entry)
	}

	return out
}

// Shutdown closes the clients. It is called with a fresh context, after the loops ended; a connection that is
// being dialled when it is called is closed as soon as the dial returns. It waits for the dialer calls that are still
// running within ctx (a dialer that ignores its context and does not return keeps its goroutine, and the error says
// how many).
func (c *Connections) Shutdown(ctx context.Context) error {
	var errs []error

	for _, name := range c.names() {
		conn := c.conns[name]

		conn.closeMu.Lock()
		conn.closed = true
		box := conn.handle.Swap(nil)
		conn.closeMu.Unlock()

		if box != nil {
			err := box.h.Close()
			if err != nil {
				errs = append(errs, fmt.Errorf("close the connection %q: %w", name, err))
			}
		}
	}

	err := c.dialers.Wait(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("the dialer calls did not return: %w", err))
	}

	return errors.Join(errs...)
}

// Contains implements [segment.Provider].
func (l *lazyBinding) Contains(ctx context.Context, lookups []segment.Lookup) error {
	b, err := l.get(ctx)
	if err != nil {
		return err
	}

	err = b.Provider.Contains(ctx, lookups)
	l.conn.observe(ctx, err)

	if err != nil {
		return fmt.Errorf("the segment provider: %w", err)
	}

	return nil
}

// Version implements [segment.Versioner].
func (l *lazyBinding) Version(ctx context.Context, name string) (string, error) {
	b, err := l.get(ctx)
	if err != nil {
		return "", err
	}

	if b.Versioner == nil {
		return "", segment.ErrNoVersion
	}

	version, err := b.Versioner.Version(ctx, name)
	if err != nil {
		return "", fmt.Errorf("the segment version: %w", err)
	}

	return version, nil
}

// RefreshMeta implements [segment.MetaWatcher]: a connection that is not connected returns an error, one whose store
// reads no metadata does nothing.
func (l *lazyBinding) RefreshMeta(ctx context.Context) error {
	b, err := l.get(ctx)
	if err != nil {
		return err
	}

	if b.Meta == nil {
		return nil
	}

	err = b.Meta.RefreshMeta(ctx)
	if err != nil {
		return fmt.Errorf("the segment metadata: %w", err)
	}

	return nil
}

// MetaOf implements [segment.MetaWatcher].
func (l *lazyBinding) MetaOf(name string) (segment.SDKMeta, bool) {
	b := l.inner.Load()
	if b == nil || b.Meta == nil {
		return segment.SDKMeta{}, false
	}

	return b.Meta.MetaOf(name)
}

// Size implements [segment.Sizer]: a connection that is not connected, or whose store has no count, returns an error.
func (l *lazyBinding) Size(ctx context.Context, name string) (int, error) {
	b, err := l.get(ctx)
	if err != nil {
		return 0, err
	}

	if b.Sizer == nil {
		return 0, ErrCannotServe
	}

	size, err := b.Sizer.Size(ctx, name)
	if err != nil {
		return 0, fmt.Errorf("the segment size: %w", err)
	}

	return size, nil
}

// Members implements [segment.SnapshotSource]: a connection that is not connected yields the error once and ends.
func (l *lazyBinding) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		b, err := l.get(ctx)
		if err != nil {
			yield("", err)

			return
		}

		if b.Source == nil {
			yield("", ErrCannotServe)

			return
		}

		failed := false

		for id, err := range b.Source.Members(ctx, name) {
			if err != nil {
				failed = true

				l.conn.observe(ctx, err)
			}

			if !yield(id, err) {
				return
			}
		}

		if !failed {
			l.conn.observe(ctx, nil)
		}
	}
}

// Capabilities implements [segment.Provider]: the binding reports the health of the store behind it and forwards its
// Init, which the relay runs once off the request path (see [lazyBinding.Init]). It forwards the optional abilities of
// the store too: the accelerator check when the connection has a cache in front of the store (known from the plan, so
// the runtime sees it before the client is up), and the existence checks once the store is bound (the runtime asks
// for them after a lookup, which binds). It does not stop the store: the connection owns it.
func (l *lazyBinding) Capabilities() segment.Capabilities {
	caps := segment.Capabilities{Initializer: l, Health: l, Reconnect: l}

	if l.conn.accelerator != nil && l.conn.accelerator().Configured {
		caps.Accelerator = l
	}

	if b := l.inner.Load(); b != nil && b.Provider != nil {
		inner := b.Provider.Capabilities()

		if inner.Existencer != nil {
			caps.Existencer = l
		}

		if inner.Atomic != nil {
			caps.Atomic = l
		}
	}

	return caps
}

// Exists implements [segment.Existencer] by asking the store behind the binding.
func (l *lazyBinding) Exists(ctx context.Context, names []string) ([]segment.State, error) {
	b, err := l.get(ctx)
	if err != nil {
		return nil, err
	}

	existencer := l.innerCapabilities(b).Existencer
	if existencer == nil {
		return nil, errNoExistence
	}

	states, err := existencer.Exists(ctx, names)
	l.conn.observe(ctx, err)

	if err != nil {
		return nil, fmt.Errorf("the segment existence check: %w", err)
	}

	return states, nil
}

// AtomicExistence implements [segment.AtomicExistencer]: what the store behind the binding says, false before it
// is bound.
func (l *lazyBinding) AtomicExistence() bool {
	b := l.inner.Load()
	if b == nil {
		return false
	}

	checker := l.innerCapabilities(b).Atomic

	return checker != nil && checker.AtomicExistence()
}

// NeedsAcceleratorCheck implements [segment.AcceleratorChecker]: what the store behind the binding says. Before it is
// bound, a connection that is up needs a check (the check binds it); one that is not up needs none.
func (l *lazyBinding) NeedsAcceleratorCheck() bool {
	b := l.inner.Load()
	if b == nil {
		return l.conn.handle.Load() != nil
	}

	checker := l.innerCapabilities(b).Accelerator

	return checker != nil && checker.NeedsAcceleratorCheck()
}

// CheckAccelerator implements [segment.AcceleratorChecker]: one check on the store behind the binding.
func (l *lazyBinding) CheckAccelerator(ctx context.Context) string {
	b, err := l.get(ctx)
	if err != nil {
		return segment.AcceleratorIdle
	}

	checker := l.innerCapabilities(b).Accelerator
	if checker == nil {
		return segment.AcceleratorIdle
	}

	return checker.CheckAccelerator(ctx)
}

// Reconnects implements [segment.ReconnectReporter]: the counts of the store behind the binding. Before the binding
// is bound, they are the counts of the connection, which a new generation of the flags does not reset (zero for a kind
// that reopens no connection itself): a resolver that takes this binding over must not read them as started again.
func (l *lazyBinding) Reconnects() segment.Reconnects {
	if b := l.inner.Load(); b != nil && b.Provider != nil {
		if reporter := b.Provider.Capabilities().Reconnect; reporter != nil {
			return reporter.Reconnects()
		}
	}

	if l.conn.reconnects != nil {
		return l.conn.reconnects()
	}

	return segment.Reconnects{}
}

// Init implements [segment.Initializer]: it runs the Init of the store behind the binding when it has one (the
// start-up probe of the store: its commands, its table, a warm client), and does nothing for a store that has none.
// A connection that is not connected yet answers [ErrNotConnected] at once, without the wait of a lookup: the relay
// asks again at its next poll, and the start never waits for it.
func (l *lazyBinding) Init(ctx context.Context) error {
	if l.inner.Load() == nil && l.conn.handle.Load() == nil {
		return ErrNotConnected
	}

	b, err := l.get(ctx)
	if err != nil {
		return err
	}

	if b.Provider == nil {
		return nil // a store that serves snapshots only has no provider of lookups
	}

	init := b.Provider.Capabilities().Initializer
	if init == nil {
		return nil
	}

	err = init.Init(ctx)
	l.conn.probed(err)

	if err != nil {
		return fmt.Errorf("the segment store check: %w", err)
	}

	return nil
}

// Health implements [segment.HealthReporter].
func (l *lazyBinding) Health() segment.Health {
	if b := l.inner.Load(); b != nil {
		if reporter := l.innerCapabilities(b).Health; reporter != nil {
			return reporter.Health()
		}

		return segment.Health{Ready: true}
	}

	if l.conn.handle.Load() != nil {
		return segment.Health{Ready: true} // connected, and nothing has asked it yet
	}

	return segment.Health{Failure: "unavailable"}
}

// innerCapabilities are the capabilities of the provider of b, none when it has no provider.
func (*lazyBinding) innerCapabilities(b *segmentruntime.Binding) segment.Capabilities {
	if b.Provider == nil {
		return segment.Capabilities{}
	}

	return b.Provider.Capabilities()
}

func (c *Connections) connect(ctx context.Context, dials *sync.WaitGroup) {
	for _, name := range c.names() {
		conn := c.conns[name]
		if !conn.needed.Load() || conn.handle.Load() != nil || ctx.Err() != nil {
			continue
		}

		// one dial in flight for each connection, apart from the others: a store that does not answer delays no other
		if !conn.dialing.CompareAndSwap(false, true) {
			continue
		}

		dials.Go(func() {
			defer conn.dialing.Store(false)

			// a panic of a dialer or a client constructor is a failed dial: the next tick dials again
			panicguard.Run(ctx, "segment store dial", func() { c.dial(ctx, name, conn) })
		})
	}
}

// dialContext is the context of one dial: bound by the connect timeout of the connection, and the FIRST dial of the
// connection also by the start deadline of the relay (whichever ends first); a redial never carries it.
func (c *Connections) dialContext(ctx context.Context, conn *connection) (context.Context, context.CancelFunc) {
	dialCtx, cancel := context.WithTimeout(ctx, conn.dialBound)

	select {
	case <-conn.first:
		return dialCtx, cancel
	default:
	}

	//nolint:forbidigo // compares against runtime-clock startDeadline
	if !time.Now().Before(c.startDeadline) {
		return dialCtx, cancel
	}

	dialCtx, endStart := context.WithDeadline(dialCtx, c.startDeadline)

	return dialCtx, func() {
		endStart()
		cancel()
	}
}

// logStuckDial says, once for the call, that the dialer call of an earlier attempt has not returned: no second call
// piles up behind it. A call that runs past its bound is a dialer that ignores its context.
func (c *Connections) logStuckDial(ctx context.Context, name string, conn *connection) {
	start := conn.callStart.Load()
	if start != nil && clock.Since(*start) > conn.dialBound && ctx.Err() == nil &&
		conn.stuckLogged.CompareAndSwap(false, true) {
		c.log.LogAttrs(ctx, slog.LevelWarn, "a segment store dial has not returned: no new dial until it does",
			slog.String("connection", name), slog.String("kind", conn.kind),
			slog.Duration("running", clock.Since(*start).Round(time.Millisecond)))
	}
}

// dial connects one connection and keeps the client.
func (c *Connections) dial(ctx context.Context, name string, conn *connection) {
	dialCtx, cancel := c.dialContext(ctx, conn)
	defer cancel()

	res := dialUntil(dialCtx, conn)
	if errors.Is(res.err, errDialRunning) {
		c.logStuckDial(ctx, name, conn)

		return
	}

	if res.err != nil && ctx.Err() == nil && dialCtx.Err() != nil {
		// the bound ended the dial: the store did not answer in time, like a store that cannot be reached
		res.err = connectcheck.Wrap(
			fmt.Errorf("%w: the dial did not end within %s or the start timeout", ErrUnavailable, conn.dialBound),
			connectcheck.ClassTimeout,
		)
	}

	// the first outcome, whichever it is, ends the wait of the lookups; a retry later waits for nobody
	defer conn.firstOnce.Do(func() { close(conn.first) })

	if res.err != nil {
		if ctx.Err() == nil {
			conn.dialFailed(res.err)
		}

		if ctx.Err() == nil && !conn.check.checking.Load() && conn.failed.CompareAndSwap(false, true) {
			c.log.LogAttrs(ctx, slog.LevelWarn, "a segment store is not reachable: its segments answer STORE_ERROR",
				slog.String("connection", name), slog.String("kind", conn.kind), slog.Any("error", res.err))
		}

		return
	}

	conn.closeMu.Lock()
	if conn.closed {
		conn.closeMu.Unlock()

		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = res.handle.Close()

		return
	}

	conn.handle.Store(&handleBox{h: res.handle})
	conn.closeMu.Unlock()
	conn.failed.Store(false)

	if conn.eager && !conn.check.hasBound() {
		conn.check.resolve(nil) // no provider has an Init to prove it: the dial is the proof
	}

	c.log.LogAttrs(ctx, slog.LevelInfo, "a segment store is connected",
		slog.String("connection", name), slog.String("kind", conn.kind))
}

// dialUntil runs a dial that may ignore its context (the client of a store that dials while it is created) and
// returns when it ends or when ctx does, whichever is first. A client that arrives after ctx ended is closed by the
// goroutine of the dial, so nothing is left open.
func dialUntil(ctx context.Context, conn *connection) dialed {
	if !conn.calling.CompareAndSwap(false, true) {
		return dialed{err: errDialRunning}
	}

	conn.check.dials.Add(1)

	started := clock.Start()
	conn.callStart.Store(&started)
	conn.stuckLogged.Store(false)

	result := make(chan dialed, 1)

	conn.owner.dialers.Go(func() {
		defer conn.calling.Store(false)

		var res dialed

		// a panic is the error of the dial: the waiter below always gets an answer
		perr := panicguard.Call(ctx, "segment store client dial", func() {
			res.handle, res.err = conn.dial(ctx)
		})
		if perr != nil {
			res = dialed{err: perr}
		}

		result <- res
	})

	select {
	case <-ctx.Done():
		// whatever the dial gives, now or later, is closed: nothing is left open
		conn.owner.dialers.Go(func() {
			if res := <-result; res.handle != nil {
				//nolint:errcheck // best-effort close during teardown or error rollback
				_ = res.handle.Close()
			}
		})

		return dialed{err: fmt.Errorf("dial: %w", context.Cause(ctx))}
	case res := <-result:
		return res
	}
}

func (c *Connections) names() []string {
	names := slices.AppendSeq(make([]string, 0, len(c.conns)), maps.Keys(c.conns))

	slices.Sort(names)

	return names
}

// await waits for the first dial of the connection to end: a connection that became needed with a generation is
// dialled at once by Run, and a lookup that arrives in that window gets the answer of the dial instead of an error.
// It returns at once when the first dial has ended, when Run has ended, or when a lookup has already waited its bound
// for this dial. The wait ends with ctx or at the lookupTimeout of the connection (the operator's bound of one
// lookup call), whichever is first; a lookup that is not served by then answers [ErrNotConnected], as it did before
// there was a wait. A Run that never starts costs the first lookup one lookupTimeout.
func (c *connection) await(ctx context.Context) error {
	select {
	case <-c.first:
		return nil
	case <-c.gaveUp:
		return nil
	case <-c.owner.stopped:
		return nil
	default:
	}

	after := c.owner.timer
	if after == nil {
		after = time.After
	}

	select {
	case <-c.first:
	case <-c.gaveUp:
	case <-c.owner.stopped:
	case <-ctx.Done():
		return fmt.Errorf("%w: waiting for the first connection: %w", ErrNotConnected, context.Cause(ctx))
	case <-after(c.wait):
		c.gaveUpOnce.Do(func() { close(c.gaveUp) })
	}

	return nil
}

func (l *lazyBinding) get(ctx context.Context) (*segmentruntime.Binding, error) {
	if b := l.inner.Load(); b != nil {
		return b, nil
	}

	box := l.conn.handle.Load()
	if box == nil {
		err := l.conn.await(ctx)
		if err != nil {
			return nil, l.conn.traceUnreached(ctx, err)
		}

		box = l.conn.handle.Load()
	}

	if box == nil {
		return nil, l.conn.traceUnreached(ctx, ErrNotConnected)
	}

	l.bindMu.Lock()
	defer l.bindMu.Unlock()

	if b := l.inner.Load(); b != nil {
		return b, nil // another caller bound it while this one waited for the lock
	}

	b, err := box.h.Bind(l.defs)
	if err != nil {
		return nil, fmt.Errorf("bind the segments: %w", err)
	}

	l.inner.Store(b)

	return b, nil
}

// orDuration is d, or def when d is not positive.
func orDuration(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}

	return def
}

// tracingOf returns the providers of the options, the zero value (tracing off) when there are none.
func tracingOf(providers *tracing.Providers) tracing.Providers {
	if providers == nil {
		return tracing.Providers{}
	}

	return *providers
}
