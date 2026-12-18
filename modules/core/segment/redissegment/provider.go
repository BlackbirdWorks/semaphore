package redissegment

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// Client is the part of a go-redis client that the provider uses. A [redis.UniversalClient] (a single node, a
// failover set or a cluster) satisfies it. TxPipelined is the pipeline that go-redis wraps in MULTI and EXEC and runs:
// the atomic check of a set uses it.
type Client interface {
	Pipeline() redis.Pipeliner
	TxPipelined(ctx context.Context, fn func(redis.Pipeliner) error) ([]redis.Cmder, error)
}

type segmentConfig struct {
	keyAny     any // the key of the set, or the prefix of the member keys, boxed once
	key        string
	versionKey string
	layout     Layout
	// missing is what a missing key of the set means for this segment, never empty.
	missing  MissingKey
	snapshot bool
}

// checked reports whether the lookups of the segment check the key of the set: a set that says missingKey unknown.
func (c *segmentConfig) checked() bool { return c.layout == LayoutSet && c.missing == MissingUnknown }

// Provider is a [segment.Provider] over Redis or Valkey through go-redis. It is safe for concurrent use.
type Provider struct {
	tx        Client          // the client's transactions, set when the existence check runs in MULTI/EXEC
	stopCtx   context.Context //nolint:containedctx // ends the calls in flight when Shutdown runs out of time
	client    Client
	primaries PrimaryFinder // the primary of a key, nil when the client is not a cluster
	observer  Observer
	segs      map[string]*segmentConfig
	closeDone chan struct{}
	closeErr  error
	closer    func() error
	stopStore context.CancelFunc
	probeSets []string // keys of the set segments that Init probes: one per namespace, see probeKeys
	probeKeys []string // member keys that Init probes for the keys layout, one per namespace
	inflight  ctxwait.Group
	maxID     int
	timeout   time.Duration
	closeOnce sync.Once
	admitMu   sync.Mutex // orders the admission of a call (check closed, then Add) against Shutdown
	lastFail  atomic.Uint32
	ready     atomic.Bool
	closed    atomic.Bool
	roScript  atomic.Bool
	script    bool // the existence check runs in one Lua script, see Options.Script
	cluster   bool // the client is a cluster: a transaction is one key, so one pipeline for each set
}

var (
	_ segment.Provider         = (*Provider)(nil)
	_ segment.Initializer      = (*Provider)(nil)
	_ segment.Shutdowner       = (*Provider)(nil)
	_ segment.Existencer       = (*Provider)(nil)
	_ segment.HealthReporter   = (*Provider)(nil)
	_ segment.AtomicExistencer = (*Provider)(nil)
)

// checkContextTimeout rejects a go-redis client that ignores the deadline of the context: it would keep a call
// waiting on the socket past the timeout of the provider. That is a client without ContextTimeoutEnabled, and one
// whose read or write timeout is negative: go-redis sets no socket deadline for it. A node client normalises the
// -2 of a caller to -1, a cluster client keeps the -2 as set, and both read a -1 as the default, so the rule is on
// the value that the client reports. A positive read, write or dial timeout below [MinSocketTimeout] is refused too:
// go-redis runs its handshake (HELLO and the init pipeline) under the read and write timeouts (initConn in redis.go)
// and the dial, TLS handshake included, under the dial timeout, so a small value fails the connection on a link with
// ordinary latency. Without [Options.Sockets] (a client that the caller made, or a test double) it accepts.
func checkContextTimeout(sockets *SocketTimeouts) error {
	if sockets == nil {
		return nil
	}

	read, write, dial := sockets.Read, sockets.Write, sockets.Dial

	if !sockets.ContextTimeoutEnabled {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, ErrContextTimeoutDisabled)
	}

	if read < 0 || write < 0 {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, ErrSocketDeadlineDisabled)
	}

	for _, timeout := range []struct {
		name  string
		value time.Duration
	}{{"ReadTimeout", read}, {"WriteTimeout", write}, {"DialTimeout", dial}} {
		if timeout.value > 0 && timeout.value < MinSocketTimeout {
			return fmt.Errorf("%w: %w: %s is %s, the least is %s", ErrInvalidOptions, ErrSocketTimeoutTooShort,
				timeout.name, timeout.value, MinSocketTimeout)
		}
	}

	return nil
}

// placements returns where the members of each segment are, for the probes of Init.
func placements(segs map[string]*segmentConfig) map[string]redisproto.SegmentOptions {
	out := make(map[string]redisproto.SegmentOptions, len(segs))
	for name, cfg := range segs {
		out[name] = redisproto.SegmentOptions{
			Layout:     cfg.layout,
			Key:        cfg.key,
			VersionKey: cfg.versionKey,
			Snapshot:   cfg.snapshot,
			MissingKey: cfg.missing,
		}
	}

	return out
}

// New returns a Provider that reads through client. The caller owns the client and closes it. A go-redis client
// must have ContextTimeoutEnabled set (Dial does it): New fails with ErrContextTimeoutDisabled when Options.Sockets
// reports a client that has not.
func New(client Client, opts *Options) (*Provider, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	if opts == nil {
		opts = &Options{}
	}

	err := opts.validate()
	if err != nil {
		return nil, err
	}

	err = checkContextTimeout(opts.Sockets)
	if err != nil {
		return nil, err
	}

	prov := &Provider{
		client:   client,
		segs:     make(map[string]*segmentConfig, len(opts.Segments)),
		observer: opts.Observer,
		timeout:  opts.Timeout,
		maxID:    opts.MaxIDBytes,
	}
	if prov.maxID == 0 {
		prov.maxID = DefaultMaxIDBytes
	}

	if prov.timeout == 0 {
		prov.timeout = DefaultTimeout
	}

	prov.cluster = opts.Deployment == DeploymentCluster
	prov.primaries = opts.Primaries

	prov.stopCtx, prov.stopStore = context.WithCancel(context.Background())

	checks := false

	for name, so := range opts.Segments {
		cfg := &segmentConfig{
			layout: so.Layout, key: so.Key, versionKey: so.VersionKey, snapshot: so.Snapshot,
			missing: MissingKey(cmp.Or(string(so.MissingKey), string(opts.MissingKey), string(MissingNotMember))),
		}
		if cfg.layout == "" {
			cfg.layout = LayoutSet
		}

		if cfg.key == "" {
			cfg.key = DefaultKey(opts.KeyPrefix, name, cfg.layout)
		}

		cfg.keyAny = cfg.key
		prov.segs[name] = cfg
		checks = checks || cfg.checked()
	}

	// the existence check is made for the segments that say unknown: no such segment, no transaction and no script
	useTx, script := atomicMode(opts, checks)
	prov.script = script

	if useTx {
		prov.tx = client
	}

	prov.probeSets, prov.probeKeys = redisproto.ProbeKeys(placements(prov.segs))

	return prov, nil
}

// atomicMode tells whether the existence check of a set is made in a transaction, and whether it is the script. Neither
// applies with Options.Atomic false and when no set segment says missingKey unknown: a missing key that is a
// non-member has no existence check.
func atomicMode(opts *Options, checks bool) (bool, bool) {
	if !checks || (opts.Atomic != nil && !*opts.Atomic) {
		return false, false
	}

	return !opts.Script, opts.Script
}

// Dial creates a go-redis client from the options and returns a Provider that owns it: Close closes the client.
func Dial(redisOpts *redis.UniversalOptions, opts *Options) (*Provider, error) {
	if redisOpts == nil {
		return nil, ErrNilClient
	}

	owned := *redisOpts
	// without it go-redis reads the socket under its own timeouts and not under the deadline of the call
	owned.ContextTimeoutEnabled = true

	client := redis.NewUniversalClient(&owned)

	own := Options{}
	if opts != nil {
		own = *opts
	}

	own.Deployment = DeploymentStandalone
	if owned.MasterName != "" {
		own.Deployment = DeploymentSentinel
	}

	own.Describe(client)

	prov, err := New(client, &own)
	if err != nil {
		_ = client.Close()

		return nil, err
	}

	prov.closer = client.Close

	return prov, nil
}

// Describe fills Deployment, Primaries and Sockets of the options from the client that go-redis made, for a caller that
// built the client from its own settings. [redis.NewUniversalClient] decides the type of the client from the settings
// and gives it back as an interface, so the type is read here and nowhere else. A cluster client is DeploymentCluster,
// with itself as the finder of the primary. A node client keeps the Deployment that the caller set (DeploymentSentinel
// for a failover client), else it is DeploymentStandalone. Sockets is what the client reports of its timeouts.
func (o *Options) Describe(client redis.UniversalClient) {
	switch typed := client.(type) {
	case *redis.ClusterClient:
		opts := typed.Options()

		o.Deployment, o.Primaries = DeploymentCluster, typed
		o.Sockets = &SocketTimeouts{
			ContextTimeoutEnabled: opts.ContextTimeoutEnabled, Read: opts.ReadTimeout, Write: opts.WriteTimeout,
			Dial: opts.DialTimeout,
		}
	case *redis.Client:
		opts := typed.Options()

		o.Primaries = nil
		o.Sockets = &SocketTimeouts{
			ContextTimeoutEnabled: opts.ContextTimeoutEnabled, Read: opts.ReadTimeout, Write: opts.WriteTimeout,
			Dial: opts.DialTimeout,
		}
	}
}

// Close closes the client when the provider owns it (see Dial) and does nothing otherwise. It is safe to call more
// than once: the first call returns the error of the client, the next ones return nil.
func (p *Provider) Close() error {
	<-p.startClose(context.Background())

	return p.closeErr
}

// group is the lookups of one set segment in one call.
type group struct {
	cfg      *segmentConfig
	members  *redis.Cmd
	exists   *redis.Cmd
	idx      []int
	scripted bool
}

// keyStep is one lookup of a keys segment.
type keyStep struct {
	cmd *redis.Cmd
	idx int
}

// plan is the scratch of one call. It holds the ids of the lookups, so it is made for each call and left to the
// garbage collector.
type plan struct {
	groups []group
	keys   []keyStep
	args   []any
}

// group returns the group of cfg that has room for one more id under the limit: a segment with more ids in a call
// is several commands in the same pipeline.
func (pl *plan) group(cfg *segmentConfig, limit int) *group {
	for i := len(pl.groups) - 1; i >= 0; i-- {
		if pl.groups[i].cfg == cfg && len(pl.groups[i].idx) < limit {
			return &pl.groups[i]
		}
	}

	pl.groups = append(pl.groups, group{cfg: cfg})

	return &pl.groups[len(pl.groups)-1]
}

const (
	// argsPerLookup is the most arguments that one lookup adds to the commands: see queue.
	argsPerLookup = 5
	// argsSlack covers the fixed arguments of the last command.
	argsSlack = 4
)

// take returns the args from start to the end of the arena, with a capacity that stops there.
func (pl *plan) take(start int) []any {
	return pl.args[start:len(pl.args):len(pl.args)]
}

// Contains implements [segment.Provider]. It sends all the lookups in one pipeline and sets the state of each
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
	scr := &plan{} // the member ids go into it: it is plain memory of this call, not a pool

	obs := Observation{Lookups: len(lookups)}

	err := p.lookup(ctx, lookups, scr, &obs)
	if obs.RoundTrips > 0 || obs.Failure == ClassUnavailable {
		p.record(
			obs.Failure,
		) // a call that reached no store operation says nothing of the store (but a client panic does)
	}

	obs.Duration = clock.Since(started)

	if p.observer != nil {
		p.observer.Observe(obs)
	}

	return err
}

// Script is the Lua script of an atomic call (see Options.Atomic) for one set: it answers the existence of the key,
// then 1 or 0 for each id, in one atomic step on the node that holds the key. It reads one key, so it runs on a
// cluster, and it has no limit on the number of ids as SMISMEMBER through unpack would.
const Script = `local out = {redis.call('EXISTS', KEYS[1])}
for i = 1, #ARGV do out[i + 1] = redis.call('SISMEMBER', KEYS[1], ARGV[i]) end
return out`

// ScriptSHA is the SHA1 of Script, which EVALSHA names. A test pins it to the script.
const ScriptSHA = "4dc3e21a3a7ca911ad25145699dd3279464e74cf"

// Status is a snapshot of the health of the provider.
type Status struct {
	// LastFailure is the class of the failure of the last call, ClassNone when it succeeded.
	LastFailure Class
	// Ready is true once Init or a call succeeded.
	Ready bool
	// Closed is true after Shutdown.
	Closed bool
}

// Status returns a snapshot of the health of the provider.
func (p *Provider) Status() Status {
	return Status{
		LastFailure: Class(p.lastFail.Load()), //nolint:gosec // G115: only record stores a Class
		Ready:       p.ready.Load(),
		Closed:      p.closed.Load(),
	}
}

// Capabilities implements [segment.Provider]: the provider starts, stops and reports on its store, and answers the
// existence check of its segments.
func (p *Provider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Initializer: p, Shutdowner: p, Existencer: p, Health: p, Atomic: p}
}

// Health implements [segment.HealthReporter].
func (p *Provider) Health() segment.Health {
	health := segment.Health{Ready: p.ready.Load(), Closed: p.closed.Load()}

	if class := Class(p.lastFail.Load()); class != ClassNone { //nolint:gosec // G115: only record stores a Class
		health.Failure = class.String()
	}

	return health
}

// Shutdown marks the provider closed, so no new call starts, waits for the calls in flight until ctx ends, and then
// closes the client when the provider owns it (see Dial). When ctx ends first it ends the calls in flight and returns
// the error of ctx: no call sends a command after Shutdown returns. A second call waits for the same calls and
// closes nothing again.
func (p *Provider) Shutdown(ctx context.Context) error {
	p.admitMu.Lock()
	p.closed.Store(true)
	p.admitMu.Unlock()

	var waitErr error

	if p.inflight.Wait(ctx) != nil {
		waitErr = fmt.Errorf("redis segment: shutdown: %w", ctx.Err())
	}

	p.stopStore()

	select {
	case <-p.startClose(context.WithoutCancel(ctx)):
		return errors.Join(waitErr, p.closeErr)
	case <-ctx.Done():
		if waitErr == nil {
			waitErr = fmt.Errorf("redis segment: shutdown: close: %w", ctx.Err())
		}

		return waitErr
	}
}

// Exists tells whether the segments are loaded: Member when the key of a set exists, NotMember when it does not,
// Unknown for a segment of the keys layout (it has no single key) or one that is not configured, or when the
// store could not answer. A failure returns a *LookupError and leaves the states of the answered names.
func (p *Provider) Exists(ctx context.Context, names []string) ([]segment.State, error) {
	out := make([]segment.State, len(names))

	if !p.admit() {
		return out, ErrClosed
	}

	defer p.inflight.Done()

	if len(names) == 0 {
		return out, nil
	}

	asked := 0

	for _, name := range names {
		if cfg := p.segs[name]; cfg != nil && cfg.layout == LayoutSet {
			asked++
		}
	}

	if asked == 0 {
		return out, nil
	}

	ctxErr := ctx.Err()
	if ctxErr != nil {
		return out, &LookupError{
			Class:          ClassCanceled,
			CallerDeadline: segmentcall.CallerDeadline(ctxErr),
			Failed:         asked,
			Total:          len(names),
		}
	}

	err := p.askExists(ctx, names, asked, out)

	return out, err
}

// AtomicExistence implements [segment.AtomicExistencer]: true when the set lookups of a missingKey unknown provider
// answer the existence of the key and the membership of the ids from one read, in MULTI/EXEC or in one script. It
// is false when the check is turned off (Options.Atomic false), when missingKey is notMember (no existence check is
// sent), and when the client has no transactions and Options.Script is not set.
func (p *Provider) AtomicExistence() bool { return p.tx != nil || p.script }

// checksKey reports whether a set segment that lives at key says missingKey unknown: its lookups check the key.
func (p *Provider) checksKey(key string) bool {
	for _, cfg := range p.segs {
		if cfg.key == key && cfg.checked() {
			return true
		}
	}

	return false
}

func (p *Provider) startClose(ctx context.Context) <-chan struct{} {
	p.closeOnce.Do(func() {
		p.closeDone = make(chan struct{})

		if p.closer == nil {
			close(p.closeDone)

			return
		}

		go func() {
			defer close(p.closeDone)

			err := panicguard.Call(ctx, "redis segment close", func() {
				p.closeErr = p.closer()
			})
			if err != nil {
				p.closeErr = err
			}
		}()
	})

	return p.closeDone
}

// askExists sends the EXISTS of the set segments of names in one pipeline and fills out. A panic of the client is
// recovered: out is left all Unknown.
func (p *Provider) askExists(ctx context.Context, names []string, asked int, out []segment.State) (err error) {
	defer func() {
		if recover() != nil {
			p.record(ClassUnavailable)

			clear(out)

			err = &LookupError{Class: ClassUnavailable, Failed: asked, Total: len(names)}
		}
	}()

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	pipe := p.client.Pipeline()
	cmds := make([]*redis.Cmd, len(names))

	for i, name := range names {
		cfg := p.segs[name]
		if cfg == nil || cfg.layout != LayoutSet {
			continue
		}

		cmds[i] = pipe.Do(callCtx, "exists", cfg.keyAny)
	}

	_, execErr := pipe.Exec(callCtx)
	res := newResult(ctx, callCtx, p.closed.Load(), execErr)

	for i, cmd := range cmds {
		if cmd == nil {
			continue
		}

		cmdErr := res.cmdErr(cmd, shapeInt)
		if cmdErr != nil {
			res.fail(1, res.classify(cmdErr))

			continue
		}

		val, valid := readInt(cmd.Val())
		if !valid {
			res.fail(1, ClassProtocol)

			continue
		}

		out[i] = segment.NotMember
		if val == 1 {
			out[i] = segment.Member
		}
	}

	if res.failed > 0 {
		p.record(res.class)

		return &LookupError{
			Class:          res.class,
			CallerDeadline: res.callerDeadline(),
			Failed:         res.failed,
			Total:          len(names),
		}
	}

	p.record(ClassNone)

	return nil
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

// callContext returns the context of one store call: the context of the caller under the timeout of the provider,
// and ended too when Shutdown gives up waiting.
func (p *Provider) callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	callCtx, cancel := context.WithTimeout(ctx, p.timeout)
	stop := context.AfterFunc(p.stopCtx, cancel)

	return callCtx, func() {
		stop()
		cancel()
	}
}

// lookup runs the pipeline. A panic of the client is recovered: nothing it left is kept, and every lookup is Unknown.
func (p *Provider) lookup(ctx context.Context, lookups []segment.Lookup, scr *plan, obs *Observation) (err error) {
	defer func() {
		if recover() == nil {
			return
		}

		for i := range lookups {
			lookups[i].State = segment.Unknown
		}

		*obs = Observation{Lookups: len(lookups), Unknown: len(lookups), Failure: ClassUnavailable}
		err = &LookupError{Class: ClassUnavailable, Failed: len(lookups), Total: len(lookups)}
	}()

	p.build(lookups, scr, obs)

	if len(scr.groups) == 0 && len(scr.keys) == 0 {
		obs.Unknown = len(lookups)

		return nil
	}

	ctxErr := ctx.Err()
	if ctxErr != nil {
		obs.Unknown = len(lookups)
		obs.Failure = ClassCanceled

		return &LookupError{Class: obs.Failure, CallerDeadline: segmentcall.CallerDeadline(ctxErr),
			Failed: len(lookups), Total: len(lookups)}
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	pipes := p.newPipes()
	p.queue(callCtx, &pipes, lookups, scr)

	pipes.exec(callCtx)

	execErr := pipes.err
	obs.RoundTrips = 1

	sent, retryErr := p.loadScripts(callCtx, lookups, scr)
	if sent {
		obs.RoundTrips = 2
	}

	res := newResult(ctx, callCtx, p.closed.Load(), execErr)
	res.note(retryErr)
	res.scan(scr)

	for i := range scr.groups {
		res.readGroup(&scr.groups[i], lookups)
	}

	for i := range scr.keys {
		res.readKey(&scr.keys[i], lookups)
	}

	obs.Answered = res.answered
	obs.Unknown = len(lookups) - res.answered

	if res.failed == 0 {
		return nil
	}

	obs.Failure = res.class

	return &LookupError{Class: res.class, CallerDeadline: res.callerDeadline(), Failed: res.failed,
		Total: len(lookups)}
}

// build groups the lookups by store command.
func (p *Provider) build(lookups []segment.Lookup, scr *plan, obs *Observation) {
	// SMISMEMBER takes at most MaxIDsPerCommand ids. A script does not unpack them, and it is the unit of atomicity:
	// all the ids of a set go in one script, so a set that is deleted during the call is seen whole or not at all.
	for i := range lookups {
		cfg := p.segs[lookups[i].Segment]
		if cfg == nil {
			continue
		}

		limit := MaxIDsPerCommand
		if p.script && cfg.checked() {
			limit = math.MaxInt
		}

		if len(lookups[i].ID) > p.maxID {
			obs.Oversized++ // never sent: the lookup stays Unknown

			continue
		}

		if cfg.layout == LayoutSet {
			g := scr.group(cfg, limit)
			g.idx = append(g.idx, i)

			continue
		}

		if lookups[i].ID == "" {
			continue // the key would be the bare prefix
		}

		scr.keys = append(scr.keys, keyStep{idx: i})
	}

	if need := argsPerLookup*len(lookups) + argsSlack; cap(scr.args) < need {
		scr.args = make([]any, 0, need)
	}
}

// record keeps the outcome of the last call for Status. A call that the caller left (ClassCanceled) is not recorded:
// it is no outcome of the store.
func (p *Provider) record(failure Class) {
	if failure == ClassCanceled {
		return // the caller left: the store did nothing, and the health of the provider says nothing of it
	}

	p.lastFail.Store(uint32(failure))

	if failure == ClassNone {
		p.ready.Store(true)
	}
}
