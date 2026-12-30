package valkeysegment

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// stepsPerSet is the commands of a set segment: its SMISMEMBER and the EXISTS of its key.
const stepsPerSet = 2

const (
	kindMembers   stepKind = iota // SMISMEMBER of the ids of one set segment
	kindSetExists                 // EXISTS of the key of a set, the command after its kindMembers
	kindKey                       // EXISTS of one member key
)

var (
	_ segment.Provider       = (*Provider)(nil)
	_ segment.Initializer    = (*Provider)(nil)
	_ segment.Shutdowner     = (*Provider)(nil)
	_ segment.Existencer     = (*Provider)(nil)
	_ segment.HealthReporter = (*Provider)(nil)

	_ segment.AtomicExistencer = (*Provider)(nil)
)

// Client is the part of a valkey-go client that the provider uses. A [valkey.Client] (a single node, a sentinel
// set or a cluster) satisfies it. The contract for a client that you pass to [New]: DoMulti returns one result for
// each command, in order, and when the connection fails inside a batch it keeps the results that were read and
// gives the error to the others. valkey-go does that only when it pipelines in the background, so create the client
// with ClientOption.AlwaysPipelining (and not DisableAutoPipelining): on its synchronous path, which it takes for a
// call that is alone on a connection, a failure replaces every result of the batch with the error, and the provider
// then answers the whole batch Unknown (the safe direction, but the answered lookups are lost). [Dial] sets both.
type Client interface {
	B() valkey.Builder
	DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult
	// Dedicate takes one connection for the pages of a snapshot scan, which must all reach the server of the first
	// one, until cancel is called. That connection must not follow a redirect or open again.
	Dedicate() (client valkey.DedicatedClient, cancel func())
	// Mode is how the client is deployed: a cluster client sends each set in a transaction of its own.
	Mode() valkey.ClientMode
	// Nodes returns one client per known cluster node so shard discovery can bypass a hung node.
	Nodes() map[string]valkey.Client
}

type segmentConfig struct {
	key        string
	versionKey string
	layout     Layout
	// metaKey is the key of the metadata hash of the segment (read for every configured segment).
	metaKey string
	// missing is what a missing key of the set means for this segment, never empty.
	missing MissingKey
	// metaVersion is true when Version() follows the metadata version (MetaVersion set and no explicit VersionKey).
	metaVersion bool
	snapshot    bool
	// unsupportedFormat is true while the last read of the metadata reported an unsupported format.
	unsupportedFormat atomic.Bool
}

// Provider is a [segment.Provider] over Valkey (or Redis) through valkey-go. It is safe for concurrent use.
type Provider struct {
	meta      metaState
	client    Client
	observer  Observer
	closeErr  error
	stopCtx   context.Context //nolint:containedctx // ends the calls in flight when Shutdown runs out of time
	stopStore context.CancelFunc
	closer    func()
	segs      map[string]*segmentConfig
	closeDone chan struct{} // closed when the owned client has closed, see startClose
	// now is the clock of the schedules of metaCheck and txCheck.
	now       func() time.Time
	tracing   tracing.Providers
	probeSets []string // keys of the set segments that Init probes: one per namespace
	probeKeys []string // member keys that Init probes for the keys layout: one per namespace
	inflight  ctxwait.Group
	// metaSegs are the names of the segments that follow the metadata of the writer, sorted; meta is what was read.
	metaSegs []string
	// metaCheck and txCheck are the schedules on which a refused metadata read and a refused transaction are tried
	// again.
	metaCheck recheck
	txCheck   recheck

	// logger is Options.Logger: the lines of the work off the request path go to it. Nil means the logger of the context.
	logger *slog.Logger
	// reconnects counts the reconnects, see reviveAfter.
	reconnects *ReconnectStats
	// detached bounds concurrent abandoned workers per cluster shard after a lookup deadline return.
	detached detachedTracker
	// shards maps the slots of a cluster to its shards, see holdBack; nil until read.
	shards atomic.Pointer[shardTable]
	// revive is the state of the reconnect that follows lookups that cannot open a lost connection, see reviveAfter.
	revive reconnectState

	txTries   atomic.Uint64
	shardsAt  atomic.Int64
	timeout   time.Duration
	maxID     int
	closeOnce sync.Once
	metaMu    sync.Mutex
	admitMu   sync.Mutex // orders the admission of a call (check closed, then Add) against Shutdown
	lastFail  atomic.Uint32
	ready     atomic.Bool
	closed    atomic.Bool
	// tx is true while the commands of a call run in MULTI/EXEC (for each slot of a cluster), see Options.Atomic.
	// Init turns it off when the store denies the transaction commands and Atomic was not set.
	tx atomic.Bool
	// metaOff is true while the store denies the read of the metadata, see disableMeta.
	metaOff atomic.Bool
	// initTried is true once Init has been called, gating background shard table refreshes.
	initTried atomic.Bool
	// shardsRefreshing serializes background CLUSTER SLOTS refreshes.
	shardsRefreshing atomic.Bool
	// shardsTransportErr records whether the last CLUSTER SLOTS attempt failed with a transport error.
	shardsTransportErr atomic.Bool
	// cluster is true when the client is a cluster: a transaction is one slot, so one DoMulti for each slot, see do.
	cluster bool
	// txExplicit is true when Atomic was set in the options: Init fails instead of turning tx off.
	txExplicit bool
	// checksKeys is true when a set segment says missingKey unknown: only the lookups of those send the EXISTS.
	checksKeys bool
}

// OwnedClient is a [Client] that the provider closes: see [NewOwning].
type OwnedClient interface {
	Client
	Close()
}

type stepKind uint8

// step is one command of a call and the lookups it answers.
type step struct {
	cfg   *segmentConfig
	idx   []int // nil for kindKey and 1-ID kindMembers/kindSetExists (index is in first)
	first int
	kind  stepKind
}

func (s *step) count() int {
	if s.idx != nil {
		return len(s.idx)
	}

	return 1
}

func (s *step) lookupIndex(pos int) int {
	if s.idx != nil {
		return s.idx[pos]
	}

	return s.first
}

// New returns a Provider that reads through client. The caller owns the client and closes it.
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

	prefix := cmp(opts.KeyPrefix, DefaultKeyPrefix)
	prov := &Provider{
		client:   client,
		segs:     make(map[string]*segmentConfig, len(opts.Segments)),
		observer: opts.Observer,
		timeout:  opts.Timeout,
		maxID:    opts.MaxIDBytes,
		now:      opts.Now,
		tracing:  opts.Tracing,

		reconnects: cmp2(opts.Reconnects, &ReconnectStats{}),
		logger:     opts.Logger,
		revive: reconnectState{
			bound: cmpDuration(opts.ConnectTimeout, valkey.DefaultDialTimeout), stop: make(chan struct{}),
		},
	}

	if prov.now == nil {
		prov.now = clock.Mono
	}

	prov.tx.Store(opts.Atomic == nil || *opts.Atomic)
	prov.txExplicit = opts.Atomic != nil

	if prov.maxID == 0 {
		prov.maxID = DefaultMaxIDBytes
	}

	if prov.timeout == 0 {
		prov.timeout = DefaultTimeout
	}

	prov.stopCtx, prov.stopStore = context.WithCancel(context.Background())
	prov.revive.epoch = prov.now()

	for name, segOpt := range opts.Segments {
		cfg := newSegmentConfig(prefix, name, &segOpt, opts.MissingKey)
		prov.segs[name] = cfg
		prov.checksKeys = prov.checksKeys || (cfg.layout == LayoutSet && cfg.missing == MissingUnknown)
	}

	prov.metaSegs = metaNames(prov.segs)
	prov.probeSets, prov.probeKeys = redisproto.ProbeKeys(placements(prov.segs))

	prov.cluster = client.Mode() == valkey.ClientModeCluster

	return prov, nil
}

// newSegmentConfig is the configuration of one segment: the defaults of its layout and key, and its missing key rule
// (its own, else the one of the options, else notMember).
func newSegmentConfig(prefix, name string, segOpt *SegmentOptions, fallback MissingKey) *segmentConfig {
	cfg := &segmentConfig{
		layout: segOpt.Layout, key: segOpt.Key, versionKey: segOpt.VersionKey, snapshot: segOpt.Snapshot,
		metaKey:     metaKeyOf(prefix, name),
		metaVersion: segOpt.MetaVersion && segOpt.VersionKey == "",
		missing:     MissingKey(cmp(string(segOpt.MissingKey), cmp(string(fallback), string(MissingNotMember)))),
	}
	if cfg.layout == "" {
		cfg.layout = LayoutSet
	}

	if cfg.key == "" {
		cfg.key = redisproto.DefaultKey(prefix, name, cfg.layout) // the name is a hash tag of a set key
	}

	return cfg
}

// NewOwning is [New] for a client that the provider owns: Close and Shutdown close it, in the background, so that a
// close that hangs never holds the caller past its deadline. [Dial] uses it.
func NewOwning(client OwnedClient, opts *Options) (*Provider, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	prov, err := New(client, opts)
	if err != nil {
		return nil, err
	}

	prov.closer = client.Close

	return prov, nil
}

// cmp returns val, or def when val is empty.
func cmp(val, def string) string {
	if val == "" {
		return def
	}

	return val
}

// Dial creates a valkey-go client from clientOpt and the client settings of opts (Pipelining, Retry and
// BlockingPipeline; their defaults are the safe ones) and returns a Provider that owns it: Close closes
// the client. The settings override the same fields of clientOpt: see [Options] for what each one trades.
func Dial(clientOpt *valkey.ClientOption, opts *Options) (*Provider, error) {
	if clientOpt == nil {
		return nil, ErrNilClient
	}

	if opts == nil {
		opts = &Options{}
	}

	err := opts.validate()
	if err != nil {
		return nil, err
	}

	err = opts.validateClient()
	if err != nil {
		return nil, err
	}

	opts = replicaDefault(clientOpt, opts)

	owned := ClientOption(clientOpt, opts)

	if opts.ConnectTimeout == 0 {
		eff := *opts
		eff.ConnectTimeout = owned.Dialer.Timeout // zero: New takes the default of valkey-go, as the client does
		opts = &eff
	}

	client, err := valkey.NewClient(owned)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInit, ErrUnavailable) // the error holds an address: not passed on
	}

	prov, err := NewOwning(client, opts)
	if err != nil {
		client.Close()

		return nil, err
	}

	return prov, nil
}

// replicaDefault returns opts with the atomic check off when the client reads from replicas and Atomic is not
// set: a transaction (MULTI) always goes to the primary, so the check would move every set lookup there. An
// explicit Atomic wins.
func replicaDefault(clientOpt *valkey.ClientOption, opts *Options) *Options {
	if opts.Atomic != nil || (clientOpt.SendToReplicas == nil && !clientOpt.ReplicaOnly) {
		return opts
	}

	eff := *opts
	eff.Atomic = new(false)

	if opts.Logger != nil {
		opts.Logger.LogAttrs(context.Background(), slog.LevelInfo,
			"valkey segments: the atomic existence check is off because the client reads from replicas; "+
				"set atomic to true to send it to the primary")
	}

	return &eff
}

// ClientOption returns the valkey-go options that Dial uses: clientOpt with the client settings of opts, which it
// does not change. A caller that makes its own client for [New] takes the same settings from it.
func ClientOption(clientOpt *valkey.ClientOption, opts *Options) valkey.ClientOption {
	owned := *clientOpt
	owned.DisableCache = true // lookups use DoMulti, which is never cached: the resolver caches
	owned.DisableRetry = !opts.Retry
	owned.AlwaysPipelining = opts.Pipelining == "" || opts.Pipelining == PipeliningAlways
	owned.DisableAutoPipelining = false
	owned.BlockingPipeline = opts.BlockingPipeline

	if replicas := owned.SendToReplicas; replicas != nil {
		// a snapshot read (SSCAN, GET of the version key) always goes to the primary: a cursor belongs to one node
		owned.SendToReplicas = func(cmd valkey.Completed) bool { return !isSnapshotCommand(cmd) && replicas(cmd) }
	}

	if owned.BlockingPipeline == 0 {
		owned.BlockingPipeline = math.MaxInt // a batch of any size stays on the shared connection
	}

	switch {
	case opts.ConnWriteTimeout > 0:
		owned.ConnWriteTimeout = opts.ConnWriteTimeout
	case owned.ConnWriteTimeout == 0:
		owned.ConnWriteTimeout = DefaultConnWriteTimeout(opts.Timeout)
	}

	return owned
}

// Close closes the client when the provider owns it (see Dial) and does nothing otherwise. It waits for the close.
// It is safe to call more than once. Use Shutdown for a close that is bound by a deadline.
func (p *Provider) Close() {
	<-p.startClose(context.Background())
}

// placements returns where the members of each segment are, for the probes of Init.
func placements(segs map[string]*segmentConfig) map[string]redisproto.SegmentOptions {
	out := make(map[string]redisproto.SegmentOptions, len(segs))
	for name, cfg := range segs {
		out[name] = redisproto.SegmentOptions{
			Layout: cfg.layout, Key: cfg.key, VersionKey: cfg.versionKey, Snapshot: cfg.snapshot,
			MissingKey: cfg.missing,
		}
	}

	return out
}

// Contains implements [segment.Provider]. It sends all the lookups in one DoMulti and sets the state of each lookup
// that the store answered. See the package documentation for the failure behaviour.
func (p *Provider) Contains(ctx context.Context, lookups []segment.Lookup) error {
	// a state that the caller left in the slice never survives a failure
	for i := range lookups {
		lookups[i].State = segment.Unknown
		lookups[i].Absent = false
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

	p.refreshShardsIfMissing(ctx)

	err := p.lookupWithReconnect(ctx, lookups, &obs, started)

	if obs.RoundTrips > 0 || obs.Failure == ClassUnavailable || obs.Failure == ClassTimeout {
		p.record(
			obs.Failure,
		) // a call that reached no store operation says nothing of the store (but a client panic or reconnect timeout does)
	}

	obs.Duration = clock.Since(started)

	p.reviveAfter(ctx, lookups, obs.Failure)
	p.refreshShardsAfter(ctx, obs.Failure)

	if p.observer != nil {
		p.observer.Observe(obs)
	}

	return err
}

func (p *Provider) refreshShardsIfMissing(ctx context.Context) {
	if p.cluster && p.shards.Load() == nil {
		p.maybeRefreshShards(ctx)
	}
}

func (p *Provider) refreshShardsAfter(ctx context.Context, failure Class) {
	if p.cluster && (p.shards.Load() == nil || (failure != ClassNone && failure != ClassCanceled)) {
		p.maybeRefreshShards(ctx)
	}
}

// plan groups the lookups by command: a set segment is one SMISMEMBER (and one EXISTS of its key unless a missing
// key is a non-member) for each MaxIDsPerCommand ids, a keys segment is one EXISTS for each id.
func (p *Provider) plan(lookups []segment.Lookup, obs *Observation) []step {
	steps := make([]step, 0, len(lookups))
	needKeyCheck := false

	for i := range lookups {
		cfg := p.segs[lookups[i].Segment]
		if cfg == nil || cfg.unsupportedFormat.Load() {
			continue
		}

		if len(lookups[i].ID) > p.maxID {
			obs.Oversized++ // never sent: the lookup stays Unknown

			continue
		}

		if cfg.layout == LayoutKeys {
			if lookups[i].ID != "" { // the key would be the bare prefix
				steps = append(steps, step{cfg: cfg, kind: kindKey, first: i})
			}

			continue
		}

		var needsCheck bool

		steps, needsCheck = addMemberLookup(steps, cfg, i)
		needKeyCheck = needKeyCheck || needsCheck
	}

	if !needKeyCheck {
		return steps
	}

	return prependKeyChecks(steps)
}

func addMemberLookup(steps []step, cfg *segmentConfig, idx int) ([]step, bool) {
	pos := lastStepOf(steps, cfg)
	if pos < 0 || steps[pos].count() >= MaxIDsPerCommand {
		return append(steps, step{cfg: cfg, kind: kindMembers, first: idx}), cfg.missing == MissingUnknown
	}

	if steps[pos].idx == nil {
		steps[pos].idx = []int{steps[pos].first, idx}
	} else {
		steps[pos].idx = append(steps[pos].idx, idx)
	}

	return steps, false
}

func prependKeyChecks(steps []step) []step {
	withKeys := make([]step, 0, len(steps)*stepsPerSet)

	// the key check comes first: a set that is created between the two commands is then Unknown or answered by
	// SMISMEMBER, never a NotMember that matches no state of the set (the two are in one MULTI/EXEC when the check
	// is atomic, see Options.Atomic)
	for _, each := range steps {
		if each.kind == kindMembers && each.cfg.missing == MissingUnknown {
			withKeys = append(withKeys, step{cfg: each.cfg, kind: kindSetExists, first: each.first, idx: each.idx})
		}

		withKeys = append(withKeys, each)
	}

	return withKeys
}

// lastStepOf is the index of the last step of cfg, or -1: the last members step of a segment, as a segment of the
// set layout has no other kind of step. The lookups of a segment are mostly next to each other, so the scan is short.
func lastStepOf(steps []step, cfg *segmentConfig) int {
	for i, each := range slices.Backward(steps) {
		if each.cfg == cfg {
			return i
		}
	}

	return -1
}

// loneFor is loneOf(steps) for the calls that need it: only a transaction on a cluster splits its commands by it, see
// [Provider.do]. Any other call gets nil and builds nothing.
func (p *Provider) loneFor(steps []step, tx bool) []bool {
	if !tx || !p.cluster {
		return nil
	}

	return loneOf(steps)
}

// loneOf marks the steps whose command needs no transaction, see [Provider.do].
func loneOf(steps []step) []bool {
	lone := make([]bool, len(steps))
	for i, each := range steps {
		lone[i] = each.kind == kindKey || (each.kind == kindMembers && each.cfg.missing != MissingUnknown)
	}

	return lone
}

// lookup runs the call. A panic of the client is recovered: nothing it left is kept, and every lookup is Unknown.
func (p *Provider) lookup(
	ctx context.Context, lookups []segment.Lookup, obs *Observation, bound time.Duration,
) (err error) {
	defer func() {
		if recover() == nil {
			return
		}

		for i := range lookups {
			lookups[i].State = segment.Unknown
			lookups[i].Absent = false
		}

		*obs = Observation{Lookups: len(lookups), Unknown: len(lookups), Failure: ClassUnavailable}
		err = &LookupError{Class: ClassUnavailable, Failed: len(lookups), Total: len(lookups)}
	}()

	steps := p.plan(lookups, obs)
	if len(steps) == 0 {
		obs.Unknown = len(lookups)

		return nil
	}

	if ctx.Err() != nil {
		return p.canceledError(ctx, lookups, obs)
	}

	cmds := p.commands(lookups, steps)

	callCtx, stop, cancel := p.callContextFor(ctx, bound)
	defer cancel()
	defer stop()

	p.startRetryTx(ctx)

	wasTx := p.tx.Load()
	replies, trips, txDenied := p.do(callCtx, cmds, p.loneFor(steps, wasTx), wasTx)

	// a user that may not run MULTI or EXEC, when Atomic was not set: the call runs again without a transaction, so
	// that no evaluation fails for it (a command is sent once: the commands are built again)
	if wasTx && !p.txExplicit && txDenied {
		p.disableTx(ctx)

		var again int

		replies, again, _ = p.do(callCtx, p.commands(lookups, steps), nil, false)
		trips += again
	}

	obs.RoundTrips = trips

	res := newResult(ctx, callCtx, p.closed.Load())
	res.read(ctx, callCtx, lookups, steps, replies)

	obs.Answered = res.answered
	obs.Unknown = len(lookups) - res.answered

	if res.failed == 0 {
		return nil
	}

	obs.Failure = res.class

	return &LookupError{Class: res.class, CallerDeadline: res.callerDeadline(ctx, res.class), Failed: res.failed,
		Total: len(lookups)}
}

func (*Provider) canceledError(ctx context.Context, lookups []segment.Lookup, obs *Observation) error {
	obs.Unknown = len(lookups)

	callerErr := segmentcall.CallerErr(ctx)
	if callerErr != nil {
		obs.Failure = ClassCanceled

		return &LookupError{
			Class:          obs.Failure,
			CallerDeadline: segmentcall.CallerDeadline(callerErr),
			Failed:         len(lookups),
			Total:          len(lookups),
		}
	}

	obs.Failure = ClassTimeout

	return &LookupError{Class: obs.Failure, Failed: len(lookups), Total: len(lookups)}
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
	callCtx, stop, cancel := p.callContextFor(ctx, p.timeout)

	return callCtx, func() {
		stop()
		cancel()
	}
}

// callContextFor is [Provider.callContext] with a bound of its own: what is left of the timeout of the provider.
func (p *Provider) callContextFor(
	ctx context.Context, bound time.Duration,
) (context.Context, func() bool, context.CancelFunc) {
	callCtx, cancel := context.WithTimeout(ctx, bound)
	stop := context.AfterFunc(p.stopCtx, cancel)

	return callCtx, stop, cancel
}

// record keeps the outcome of the last call for Status. A call that the caller left (ClassCanceled) is not recorded:
// it is no outcome of the store.
func (p *Provider) record(failure Class) {
	if failure == ClassCanceled {
		return
	}

	p.lastFail.Store(uint32(failure))

	if failure == ClassNone {
		p.ready.Store(true)
	}
}

// cmp2 returns val, or def when val is nil.
func cmp2[T any](val, def *T) *T {
	if val == nil {
		return def
	}

	return val
}

// cmpDuration returns val, or def when val is not positive.
func cmpDuration(val, def time.Duration) time.Duration {
	if val <= 0 {
		return def
	}

	return val
}
