package dynamosegment

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
)

type segmentConfig struct {
	versionKey string
	layout     Layout
	// missing is what a set segment that has no item means for this segment, never empty.
	missing     MissingKey
	metaVersion bool
	// wrongSeen is true while the item of the set is reported as of the wrong type, see reportWrongType.
	wrongSeen atomic.Bool
}

// Provider is a [segment.Provider] over a DynamoDB table. It is safe for concurrent use.
type Provider struct {
	observer   Observer
	accel      Client
	client     Client
	failed     map[string]error
	names      map[string]string
	segs       map[string]*segmentConfig
	afterStop  func(func()) (unhook func() bool)
	meta       map[string]metaEntry
	window     map[string]time.Time
	jitter     func() float64
	wait       func(ctx context.Context, d time.Duration) error
	now        func() time.Time
	tokens     map[string]string
	stop       context.CancelFunc
	accelStats *Accelerator
	projection string
	table      string
	inflight   ctxwait.Group
	// windows is the number of segments with a consistent window held in window; it is written with metaMu held, and
	// read without it so that a call with no window open takes no lock.
	windows atomic.Int64
	maxID      int
	timeout    time.Duration
	interval   time.Duration
	windowLen  time.Duration
	lookupWait time.Duration
	admitMu    sync.Mutex
	metaMu     sync.Mutex
	closed     atomic.Bool
	status     atomic.Uint32
	consistent bool
}

var (
	_ segment.Provider           = (*Provider)(nil)
	_ segment.Initializer        = (*Provider)(nil)
	_ segment.Shutdowner         = (*Provider)(nil)
	_ segment.HealthReporter     = (*Provider)(nil)
	_ segment.AcceleratorChecker = (*Provider)(nil)
)

// New returns a Provider that reads through client. The caller owns the client: the provider never closes it.
func New(client Client, opts *Options) (*Provider, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: nil client", ErrInvalidOptions)
	}

	if opts == nil {
		opts = &Options{}
	}

	err := opts.validate()
	if err != nil {
		return nil, err
	}

	prov := &Provider{
		client:     client,
		table:      opts.Table,
		consistent: opts.ConsistentRead,
		observer:   opts.Observer,
		timeout:    opts.Timeout,
		lookupWait: opts.LookupTimeout,
		maxID:      opts.MaxIDBytes,
		segs:       make(map[string]*segmentConfig, len(opts.Segments)),
		meta:       map[string]metaEntry{},
		failed:     map[string]error{},
		window:     map[string]time.Time{},
		tokens:     map[string]string{},
		now:        opts.Now,
		wait:       opts.Wait,
		jitter:     opts.Jitter,
		interval:   cmp.Or(opts.MetaInterval, DefaultMetaInterval),
		accel:      opts.Accelerated,
	}

	stopCtx, stop := context.WithCancel(context.Background())
	prov.stop = stop
	prov.afterStop = func(fn func()) func() bool { return context.AfterFunc(stopCtx, fn) }

	prov.windowLen = prov.interval

	if prov.accel != nil {
		prov.accel = daxReads{Client: prov.accel}
		prov.windowLen = AcceleratedWindow(prov.interval, opts.AcceleratedItemTTL)

		prov.accelStats = opts.AcceleratorStats
		if prov.accelStats == nil {
			prov.accelStats = NewAccelerator()
		}
	}

	prov.defaultSeams()

	if prov.timeout == 0 {
		prov.timeout = DefaultTimeout
	}

	if prov.maxID == 0 || prov.maxID > dynamoproto.MaxIDBytes {
		prov.maxID = dynamoproto.MaxIDBytes
	}

	prov.projection, prov.names = projection()

	for name, seg := range opts.Segments {
		layout := seg.Layout
		if layout == "" {
			layout = LayoutKeys
		}

		prov.segs[name] = &segmentConfig{
			layout: layout, versionKey: seg.VersionKey, metaVersion: seg.MetaVersion,
			missing: MissingKey(cmp.Or(string(seg.MissingKey), string(opts.MissingKey), string(MissingNotMember))),
		}
	}

	return prov, nil
}

// Contains implements [segment.Provider]. It sends all the lookups in one BatchGetItem and sets the state of each
// lookup that the store answered. See the package documentation for the failure behaviour.
func (p *Provider) Contains(ctx context.Context, lookups []segment.Lookup) error {
	// a state that the caller left in the slice never survives a failure
	for i := range lookups {
		lookups[i].State = segment.Unknown
	}

	if !p.admit() {
		return ErrClosed
	}

	defer p.inflight.Done()

	if len(lookups) == 0 {
		return nil
	}

	started := clock.Start()
	obs := Observation{Lookups: len(lookups)}
	err := p.lookup(ctx, lookups, &obs)

	if obs.RoundTrips > 0 && p.accel == nil {
		p.record(obs.Failure) // a call that sent nothing says nothing of the store
	}

	obs.Duration = clock.Since(started)

	if p.observer != nil {
		p.observer.Observe(obs)
	}

	return err
}

// Status is a snapshot of the health of the provider.
type Status struct {
	// LastFailure is the class of the failure of the last call, ClassNone when it succeeded.
	LastFailure Class
	// Ready is true once a call succeeded.
	Ready bool
	// Closed is true after Shutdown.
	Closed bool
	// Accelerated is true when the provider has a DAX client.
	Accelerated bool
	// AcceleratorFailure is the class of the failure of the last request to the DAX client, ClassNone when it
	// succeeded or none was sent: the state of the cluster apart from the table.
	AcceleratorFailure Class
	// AcceleratorReady is true once a request to the DAX client succeeded.
	AcceleratorReady bool
}

// AcceleratorStatus is the state of the DAX client with its counters; Configured is false without one.
func (p *Provider) AcceleratorStatus() segment.AcceleratorStatus {
	if p.accelStats == nil {
		return segment.AcceleratorStatus{}
	}

	return p.accelStats.Status()
}

// Status returns a snapshot of the health of the provider.
func (p *Provider) Status() Status {
	last, ready := unpackStatus(p.status.Load())
	out := Status{LastFailure: last, Ready: ready, Closed: p.closed.Load(), Accelerated: p.accel != nil}

	if p.accelStats != nil {
		out.AcceleratorFailure, out.AcceleratorReady = p.accelStats.outcome()
	}

	return out
}

// Capabilities implements [segment.Provider]: the provider checks its table at the start, stops its calls on
// Shutdown and reports its health.
func (p *Provider) Capabilities() segment.Capabilities {
	caps := segment.Capabilities{Initializer: p, Shutdowner: p, Health: p}

	if p.accel != nil {
		caps.Accelerator = p
	}

	return caps
}

// Health implements [segment.HealthReporter].
func (p *Provider) Health() segment.Health {
	status := p.Status()
	health := segment.Health{Ready: status.Ready, Closed: status.Closed}

	if status.LastFailure != ClassNone {
		health.Failure = status.LastFailure.String()
	}

	return health
}

// Init implements [segment.Initializer]: one consistent BatchGetItem that checks that the table can be read and warms
// the client (the connection, the credentials): the metadata items of the segments that follow them, or, when no
// segment does, a key that cannot exist. A table that cannot be read fails the check with the class of the failure.
// The relay runs it once for each connection, off the request path and under the request timeout of the connection.
func (p *Provider) Init(ctx context.Context) error {
	if !p.admit() {
		return ErrClosed
	}
	defer p.inflight.Done()

	err := p.readAllMeta(ctx)
	if err == nil && len(p.followers()) == 0 {
		err = p.probe(ctx)
	}

	// DAX is checked apart and never fails the start: a bad endpoint or a missing dax: permission is logged once
	p.probeAccelerator(ctx)

	if err != nil {
		return fmt.Errorf("dynamodb segment: init: %w", err)
	}

	return nil
}

// Shutdown marks the provider closed, so no new call starts, waits for the calls in flight until ctx ends, and then
// ends them. The client belongs to the caller and stays open. A second call returns nil.
func (p *Provider) Shutdown(ctx context.Context) error {
	p.admitMu.Lock()
	p.closed.Store(true)
	p.admitMu.Unlock()

	var err error

	if p.inflight.Wait(ctx) != nil {
		err = fmt.Errorf("dynamodb segment: shutdown: %w", ctx.Err())
	}

	p.stop() // every call context ends, now and for a call that starts later

	return err
}

// admit lets a call in unless Shutdown has begun. The check and the Add are one step under the lock, so Shutdown
// never waits on a group that a call joins after the wait began. The caller calls Done on the group when it returns.
func (p *Provider) admit() bool {
	p.admitMu.Lock()
	defer p.admitMu.Unlock()

	if p.closed.Load() {
		return false
	}

	p.inflight.Add()

	return true
}

// callContext returns the context of one store call: the context of the caller under the timeout of the provider, and
// ended too when Shutdown gives up waiting.
func (p *Provider) callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return p.boundedContext(ctx, p.timeout)
}

// boundedContext is [Provider.callContext] with the timeout of the caller.
func (p *Provider) boundedContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)

	// the call context ends when Shutdown gives up waiting, also when that was before the call began; the
	// registration goes with the call
	unhook := p.afterStop(cancel)

	return callCtx, func() {
		unhook()
		cancel()
	}
}

// classifierFor returns the classifier of a call: the contexts of the call say who ended it.
func (p *Provider) classifierFor(ctx, callCtx context.Context) classifier {
	return func(err error) Class {
		return segmentcall.Classify(err, segmentcall.CallOf(ctx, callCtx, p.closed.Load()), readingOf(err))
	}
}

// record keeps the outcome of the last call for Status. A call that the caller left (ClassCanceled) is not recorded:
// it is no outcome of the store.
func (p *Provider) record(failure Class) {
	if failure == ClassCanceled {
		return
	}

	for {
		old := p.status.Load()
		_, ready := unpackStatus(old)

		next := packStatus(failure, ready || failure == ClassNone)
		if next == old || p.status.CompareAndSwap(old, next) {
			return
		}
	}
}

// packStatus packs the last failure and the ready flag in one word, so that Status reads the two as one.
func packStatus(last Class, ready bool) uint32 {
	word := uint32(last) << 1
	if ready {
		word |= 1
	}

	return word
}

func unpackStatus(word uint32) (Class, bool) { return Class(word >> 1 & math.MaxUint8), word&1 == 1 }

var errNoSegment = errors.New("dynamodb segment: not configured")

func (p *Provider) segmentConfigOf(name string) (*segmentConfig, error) {
	cfg, ok := p.segs[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q: %w", errNoSegment, name, segment.ErrSegmentMissing)
	}

	return cfg, nil
}

// defaultSeams gives the clock, the wait, the jitter and the lookup timeout their production values.
func (p *Provider) defaultSeams() {
	if p.now == nil {
		p.now = clock.Mono
	}

	if p.wait == nil {
		p.wait = ctxwait.Sleep
	}

	if p.jitter == nil {
		p.jitter = jitter.Fraction
	}

	if p.lookupWait == 0 {
		p.lookupWait = DefaultLookupTimeout
	}
}
