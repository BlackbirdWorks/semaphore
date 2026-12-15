package valkeysegment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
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
}

type segmentConfig struct {
	key        string
	versionKey string
	layout     Layout
	// metaKey is the key of the metadata of the segment when the version of the segment is the one of the metadata
	// (see SegmentOptions.MetaVersion), empty for a segment with a version key or none.
	metaKey string
	// missing is what a missing key of the set means for this segment, never empty.
	missing  MissingKey
	snapshot bool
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
	// shards maps the slots of a cluster to its shards, see holdBack; nil until read.
	shards atomic.Pointer[shardTable]
	// revive is the state of the reconnect that follows lookups that cannot open a lost connection, see reviveAfter.
	revive reconnectState

	txTries   atomic.Uint64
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
	// cluster is true when the client is a cluster: a transaction is one slot, so one DoMulti for each slot, see do.
	cluster bool
	// txExplicit is true when Atomic was set in the options: Init fails instead of turning tx off.
	txExplicit bool
	// checksKeys is true when a set segment says missingKey unknown: only the lookups of those send the EXISTS.
	checksKeys bool
}

var (
	_ segment.Provider       = (*Provider)(nil)
	_ segment.Initializer    = (*Provider)(nil)
	_ segment.Shutdowner     = (*Provider)(nil)
	_ segment.Existencer     = (*Provider)(nil)
	_ segment.HealthReporter = (*Provider)(nil)

	_ segment.AtomicExistencer = (*Provider)(nil)
)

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

	if moded, ok := client.(interface{ Mode() valkey.ClientMode }); ok {
		prov.cluster = moded.Mode() == valkey.ClientModeCluster
	}

	return prov, nil
}

// newSegmentConfig is the configuration of one segment: the defaults of its layout and key, and its missing key rule
// (its own, else the one of the options, else notMember).
func newSegmentConfig(prefix, name string, segOpt *SegmentOptions, fallback MissingKey) *segmentConfig {
	cfg := &segmentConfig{
		layout: segOpt.Layout, key: segOpt.Key, versionKey: segOpt.VersionKey, snapshot: segOpt.Snapshot,
		metaKey: metaKeyOf(prefix, name, segOpt),
		missing: MissingKey(cmp(string(segOpt.MissingKey), cmp(string(fallback), string(MissingNotMember)))),
	}
	if cfg.layout == "" {
		cfg.layout = LayoutSet
	}

	if cfg.key == "" {
		cfg.key = redisproto.DefaultKey(prefix, name, cfg.layout) // the name is a hash tag of a set key
	}

	return cfg
}

// OwnedClient is a [Client] that the provider closes: see [NewOwning].
type OwnedClient interface {
	Client
	Close()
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

// stepsPerSet is the commands of a set segment: its SMISMEMBER and the EXISTS of its key.
const stepsPerSet = 2

type stepKind uint8

const (
	kindMembers   stepKind = iota // SMISMEMBER of the ids of one set segment
	kindSetExists                 // EXISTS of the key of a set, the command after its kindMembers
	kindKey                       // EXISTS of one member key
)

// step is one command of a call and the lookups it answers.
type step struct {
	cfg  *segmentConfig
	idx  []int
	kind stepKind
}

// Contains implements [segment.Provider]. It sends all the lookups in one DoMulti and sets the state of each lookup
// that the store answered. See the package documentation for the failure behaviour.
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

	bound, err := p.awaitReconnect(ctx, lookups, &obs)
	if err == nil {
		err = p.lookup(ctx, lookups, &obs, bound)
	}

	if obs.RoundTrips > 0 || obs.Failure == ClassUnavailable {
		p.record(
			obs.Failure,
		) // a call that reached no store operation says nothing of the store (but a client panic does)
	}

	obs.Duration = clock.Since(started)

	p.reviveAfter(ctx, lookups, obs.Failure)

	if p.observer != nil {
		p.observer.Observe(obs)
	}

	return err
}

// result accumulates the outcome of the commands of one call.
type result struct {
	ctx      context.Context //nolint:containedctx // the scratch of one call, never stored
	callCtx  context.Context //nolint:containedctx // the scratch of one call, never stored
	callerDl time.Time       // the deadline of the caller: it is the caller's by deadline only once that instant passed
	answered int
	failed   int
	class    Class
	closed   bool // the provider was shut down when the call ended
	// callerBound: the deadline of the caller is no later than the deadline of the call, so a deadline that ended the
	// call is the caller's (decided from the contexts, never from which error reached the provider first)
	callerBound bool
	// budget: the deadline of ctx is the budget of the relay for this call ([segment.IsBudget]): a store that is too
	// slow for it is a timeout of the store, never an affair of the caller
	budget bool
	// deadlineRace: the call ended as ClassCanceled by the deadline of the caller before its context reported it
	deadlineRace bool
}

// newResult starts the reading of the replies of one call.
func newResult(ctx, callCtx context.Context, closed bool) result {
	callerDl, hasCaller := ctx.Deadline()
	callDl, hasCall := callCtx.Deadline()

	budget := segment.IsBudget(ctx)

	return result{ctx: ctx, callCtx: callCtx, closed: closed, budget: budget, callerDl: callerDl,
		callerBound: !budget && hasCaller && hasCall && !callerDl.After(callDl)}
}

// isMalformed tells whether err is a parse or protocol error: not a transport or context error and not an error
// reply of the store.
func isMalformed(err error) bool {
	if err == nil {
		return false
	}

	_, isReply := valkey.IsValkeyErr(err)

	return !isReply && !isTransportErr(err)
}

// isTransportErr tells whether err is the end of the connection or of the context, or a failure to get one, see
// [redisproto.IsTransportErr]; the closed client and the missing address or slot of valkey-go are added.
func isTransportErr(err error) bool {
	return redisproto.IsTransportErr(err, valkey.ErrClosing, valkey.ErrNoAddr, valkey.ErrNoSlot)
}

// classify gives the class of an error of the call by the rule of [redisproto.Classify].
func (r *result) classify(err error) Class {
	_, isReply := valkey.IsValkeyErr(err)

	// the socket reports the deadline of the caller at that instant at the earliest: an error before it (the timeout of
	// the connection, which can be shorter) is the store's, however the deadlines are ordered
	bound := r.callerBound && !time.Now().Before(r.callerDl)
	call := redisproto.Call{Caller: r.callerErr(), Timer: r.callCtx.Err(), Closed: r.closed, CallerBound: bound}
	class := redisproto.Classify(err, call, redisproto.Reading{Protocol: isMalformed(err), Reply: isReply})

	if class == ClassCanceled && call.Caller == nil && bound && redisproto.DeadlineError(err, call) {
		r.deadlineRace = true
	}

	return class
}

// callerDeadline tells that a call that ended with class (the class of its failure, from [result.classify] or
// [result.fail]) ended as a class of the caller (ClassCanceled) because its deadline passed. Lookups and Init ask
// it the same way, with the class they decided.
func (r *result) callerDeadline(class Class) bool {
	return class == ClassCanceled && (redisproto.CallerDeadline(r.callerErr()) || r.deadlineRace)
}

// callerErr is the error of the context of the caller. The end of the budget of the relay is not one: the relay
// bounds the call, so the store that did not answer in time is a timeout.
func (r *result) callerErr() error {
	err := r.ctx.Err()
	if err == nil || (r.budget && errors.Is(err, context.DeadlineExceeded)) {
		return nil
	}

	return fmt.Errorf("valkey segment: caller: %w", err)
}

func (r *result) fail(n int, class Class) {
	r.failed += n
	// keep the most severe class (the lowest value that is not none)
	if r.class == ClassNone || class < r.class {
		r.class = class
	}
}

// decoded is the reply of one step, read once: the error of the command (an error reply or a transport error, which
// fail only that command), or the values.
type decoded struct {
	err     error
	members []int64 // kindMembers
	flag    bool    // kindSetExists and kindKey: the key exists
}

// reply is what the store answered to one step: the message, and the error of the command (an error reply or a
// transport error).
type reply struct {
	err error
	msg valkey.ValkeyMessage
}

// replyOf reads the result of one command.
func replyOf(res valkey.ValkeyResult) reply {
	msg, err := res.ToMessage()

	return reply{msg: msg, err: err}
}

// decodeAll reads the reply of every step once. It reports false when a reply has a shape that its command does
// not return: that means the stream of the connection cannot be trusted. An error reply or a transport error is not
// a shape problem: it fails its own command only.
func decodeAll(steps []step, replies []reply) ([]decoded, bool) {
	decs := make([]decoded, len(steps))

	for i := range steps {
		decs[i].err = replies[i].err
		if decs[i].err != nil {
			continue
		}

		var err error

		switch steps[i].kind {
		case kindMembers:
			decs[i].members, err = membersOf(replies[i].msg, len(steps[i].idx))
		case kindSetExists, kindKey:
			decs[i].flag, err = flagOf(replies[i].msg)
		}

		if err != nil {
			return nil, false
		}
	}

	return decs, true
}

// read sets the states from the replies, in the order of the steps. A malformed reply anywhere in the call means
// the stream of the connection cannot be trusted: no answer of the call is kept. A transport error fails only the
// commands that got no reply (the ones before it were read whole, and so were the ones of a healthy cluster node).
func (r *result) read(lookups []segment.Lookup, steps []step, replies []reply) {
	if len(replies) != len(steps) {
		r.fail(sent(steps), ClassProtocol)

		return
	}

	for i := range replies {
		if isMalformed(replies[i].err) {
			r.fail(sent(steps), ClassProtocol)

			return
		}
	}

	// a reply of the wrong shape anywhere means that nothing of the call is trusted, as a malformed one does
	decs, ok := decodeAll(steps, replies)
	if !ok {
		r.fail(sent(steps), ClassProtocol)

		return
	}

	for i, each := range steps {
		switch each.kind {
		case kindKey:
			r.readKey(&each, lookups, &decs[i])
		case kindMembers:
			var exists *decoded
			if i > 0 && steps[i-1].kind == kindSetExists {
				exists = &decs[i-1]
			}

			r.readMembers(&each, lookups, &decs[i], exists)
		case kindSetExists:
		}
	}
}

// sent is the number of lookups that a call put on the wire.
func sent(steps []step) int {
	total := 0

	for _, each := range steps {
		if each.kind != kindSetExists {
			total += len(each.idx)
		}
	}

	return total
}

func flag(res valkey.ValkeyResult) (bool, error) {
	val, err := res.ToInt64() // an integer reply only: AsInt64 would also read a bulk string
	if err != nil {
		return false, err //nolint:wrapcheck // valkey.IsValkeyErr type-asserts the error: it must stay unwrapped
	}

	return flagValue(val)
}

// parseMembers reads the reply of an SMISMEMBER of want ids: an array of that many integers, each 0 or 1.
func parseMembers(res valkey.ValkeyResult, want int) ([]int64, error) {
	msg, err := res.ToMessage()
	if err != nil {
		return nil, err //nolint:wrapcheck // valkey.IsValkeyErr type-asserts the error: it must stay unwrapped
	}

	return membersOf(msg, want)
}

func flagOf(msg valkey.ValkeyMessage) (bool, error) {
	val, err := msg.ToInt64()
	if err != nil {
		return false, ErrProtocol
	}

	return flagValue(val)
}

func flagValue(val int64) (bool, error) {
	if val != 0 && val != 1 {
		return false, ErrProtocol
	}

	return val == 1, nil
}

// membersOf reads an array message of want integers, each 0 or 1. valkey-go has no public way to tell a RESP array
// from a RESP set (IsArray and ToArray accept both), so a set reply of the right length and values is read as the
// array it stands for. A wrong length, a null, a string or a value other than 0 or 1 is a protocol error.
func membersOf(msg valkey.ValkeyMessage, want int) ([]int64, error) {
	items, err := msg.ToArray()
	if err != nil || len(items) != want {
		return nil, ErrProtocol
	}

	replies := make([]int64, len(items))

	for pos := range items {
		replies[pos], err = items[pos].ToInt64() // an integer only: a null or a string is not a reply
		if err != nil || (replies[pos] != 0 && replies[pos] != 1) {
			return nil, ErrProtocol
		}
	}

	return replies, nil
}

func (r *result) readKey(each *step, lookups []segment.Lookup, dec *decoded) {
	if dec.err != nil {
		r.fail(1, r.classify(dec.err))

		return
	}

	lookups[each.idx[0]].State = segment.NotMember
	if dec.flag {
		lookups[each.idx[0]].State = segment.Member
	}

	r.answered++
}

func (r *result) readMembers(each *step, lookups []segment.Lookup, mem, exists *decoded) {
	if mem.err != nil {
		r.fail(len(each.idx), r.classify(mem.err))

		return
	}

	// A member is certain whatever the key check says. A non-member needs the key to exist.
	known, keyExists := exists == nil, exists == nil

	if exists != nil {
		keyExists, known = exists.flag, exists.err == nil
	}

	for pos, reply := range mem.members {
		switch {
		case reply == 1:
			lookups[each.idx[pos]].State = segment.Member
			r.answered++
		case known && keyExists:
			lookups[each.idx[pos]].State = segment.NotMember
			r.answered++
		case known:
			// the key is missing: the segment is not loaded, the lookup stays unknown
		default:
			r.fail(1, r.classify(exists.err))
		}
	}
}

// Status is a snapshot of the health of the provider.
type Status struct {
	// LastFailure is the class of the failure of the last call, ClassNone when it succeeded.
	LastFailure Class
	// Ready is true once Init or a call succeeded.
	Ready bool
	// Closed is true after Shutdown.
	Closed bool
	// Transaction is true while the commands of a call run in MULTI/EXEC (Options.Atomic). It is turned off, with
	// one warning, when Atomic was not set and the store denies MULTI or EXEC, and back on, with one line, when a
	// try (first after a minute, then at twice the wait, to 15 minutes) shows that the store allows them.
	Transaction bool
	// MetadataDenied is true while the store denies the read of the metadata of the segments that follow it (no
	// HMGET): the same schedule of tries turns it back to false when the permission is granted.
	MetadataDenied bool
	// TransactionTries is the number of tries to turn the transaction back on that have ended. A try is one
	// MULTI/EXEC round trip made in the background; it is not counted in the round trips of an evaluation.
	TransactionTries uint64
}

// Status returns a snapshot of the health of the provider.
func (p *Provider) Status() Status {
	return Status{
		LastFailure: Class(p.lastFail.Load()), //nolint:gosec // G115: only record stores a Class
		Ready:       p.ready.Load(),
		Closed:      p.closed.Load(),
		Transaction: p.tx.Load(),

		MetadataDenied:   p.metaOff.Load(),
		TransactionTries: p.txTries.Load(),
	}
}

// Capabilities implements [segment.Provider]: the provider starts, stops and reports on its store, and answers the
// existence check of its segments.
func (p *Provider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Initializer: p, Shutdowner: p, Existencer: p, Health: p, Atomic: p, Reconnect: p}
}

// Reconnects implements [segment.ReconnectReporter].
func (p *Provider) Reconnects() segment.Reconnects { return p.reconnects.Snapshot() }

// Health implements [segment.HealthReporter].
func (p *Provider) Health() segment.Health {
	health := segment.Health{Ready: p.ready.Load(), Closed: p.closed.Load()}

	if class := Class(p.lastFail.Load()); class != ClassNone { //nolint:gosec // G115: only record stores a Class
		health.Failure = class.String()
	}

	return health
}

// AtomicExistence implements [segment.AtomicExistencer]: true when missingKey is unknown and the check is on
// (Options.Atomic), so the EXISTS and the SMISMEMBER of a set are one MULTI/EXEC. With missingKey notMember no
// existence check is sent and it is false.
func (p *Provider) AtomicExistence() bool { return p.tx.Load() && p.checksKeys }

// Shutdown marks the provider closed, so no new call starts, waits for the calls in flight until ctx ends, and then
// closes the client when the provider owns it (see Dial). The close runs in the background: Shutdown returns the error
// of ctx when ctx ends first, in the wait for the calls or in the close, and the late close ends by itself. When ctx
// ends first it ends the calls in flight: no call sends a command after Shutdown returns. A second call waits for the
// same calls and closes nothing again.
func (p *Provider) Shutdown(ctx context.Context) error {
	p.admitMu.Lock()
	p.closed.Store(true)
	p.admitMu.Unlock()
	// a reconnect in flight ends now: Shutdown does not wait for it
	p.revive.stopOnce.Do(func() { close(p.revive.stop) })

	var waitErr error

	if p.inflight.Wait(ctx) != nil {
		waitErr = fmt.Errorf("valkey segment: shutdown: %w", ctx.Err())
	}

	p.stopStore()

	// valkey-go can wait for its own timer when it closes a connection of a silent peer: the close runs in the
	// background and Shutdown returns at the deadline. The close happens once and ends by itself.
	select {
	case <-p.startClose(context.WithoutCancel(ctx)):
		return errors.Join(waitErr, p.closeErr)
	case <-ctx.Done():
		if waitErr == nil {
			waitErr = fmt.Errorf("valkey segment: shutdown: close: %w", ctx.Err())
		}
	}

	return waitErr
}

// startClose starts the close of the owned client, once, in the background, and returns the channel that is closed
// when it has ended. A client with no owner is closed already.
func (p *Provider) startClose(ctx context.Context) <-chan struct{} {
	p.closeOnce.Do(func() {
		p.closeDone = make(chan struct{})

		if p.closer == nil {
			close(p.closeDone)

			return
		}

		go func() {
			defer close(p.closeDone)

			p.closeErr = panicguard.Call(ctx, "valkey segment close", p.closer)
		}()
	})

	return p.closeDone
}

// plan groups the lookups by command: a set segment is one SMISMEMBER (and one EXISTS of its key unless a missing
// key is a non-member) for each MaxIDsPerCommand ids, a keys segment is one EXISTS for each id.
func (p *Provider) plan(lookups []segment.Lookup, obs *Observation) []step {
	var steps []step

	open := map[*segmentConfig]int{} // the last members step of a segment, by index

	for i := range lookups {
		cfg := p.segs[lookups[i].Segment]
		if cfg == nil {
			continue
		}

		if len(lookups[i].ID) > p.maxID {
			obs.Oversized++ // never sent: the lookup stays Unknown

			continue
		}

		if cfg.layout == LayoutKeys {
			if lookups[i].ID != "" { // the key would be the bare prefix
				steps = append(steps, step{cfg: cfg, kind: kindKey, idx: []int{i}})
			}

			continue
		}

		pos, ok := open[cfg]
		if !ok || len(steps[pos].idx) >= MaxIDsPerCommand {
			pos = len(steps)
			open[cfg] = pos
			steps = append(steps, step{cfg: cfg, kind: kindMembers})
		}

		steps[pos].idx = append(steps[pos].idx, i)
	}

	if !p.checksKeys {
		return steps
	}

	withKeys := make([]step, 0, len(steps)*stepsPerSet)

	// the key check comes first: a set that is created between the two commands is then Unknown or answered by
	// SMISMEMBER, never a NotMember that matches no state of the set (the two are in one MULTI/EXEC when the check
	// is atomic, see Options.Atomic)
	for _, each := range steps {
		if each.kind == kindMembers && each.cfg.missing == MissingUnknown {
			withKeys = append(withKeys, step{cfg: each.cfg, kind: kindSetExists, idx: each.idx})
		}

		withKeys = append(withKeys, each)
	}

	return withKeys
}

// loneOf marks the steps whose command needs no transaction, see [Provider.do].
func loneOf(steps []step) []bool {
	lone := make([]bool, len(steps))
	for i, each := range steps {
		lone[i] = each.kind == kindKey || (each.kind == kindMembers && each.cfg.missing != MissingUnknown)
	}

	return lone
}

// commands builds the command of each step.
func (p *Provider) commands(lookups []segment.Lookup, steps []step) []valkey.Completed {
	builder := p.client.B()
	cmds := make([]valkey.Completed, 0, len(steps))

	for _, each := range steps {
		switch each.kind {
		case kindMembers:
			cmds = append(cmds, builder.Smismember().Key(each.cfg.key).Member(idsOf(lookups, each.idx)...).Build())
		case kindSetExists:
			cmds = append(cmds, builder.Exists().Key(each.cfg.key).Build())
		case kindKey:
			cmds = append(cmds, builder.Exists().Key(each.cfg.key+lookups[each.idx[0]].ID).Build())
		}
	}

	return cmds
}

// do sends the commands and returns the reply of each and the number of round trips (one for each DoMulti). lone[i]
// is true for a command that needs no transaction because it is atomic by itself and no other command of the call
// must see the same instant: the EXISTS of one member key, and the SMISMEMBER of a set when no EXISTS of its key is
// sent. With Options.Atomic off the commands go in one DoMulti. With it on (the default) they go in MULTI ... EXEC in
// one DoMulti: one flush and one round trip, and the server runs them with nothing in between. A cluster client
// cannot do that: MULTI cannot span slots, and valkey-go panics when one DoMulti mixes a transaction with commands of
// other slots. There the commands of the lone kind go in one plain DoMulti (valkey-go sends it to each node as it
// did before the transaction), and the other commands go in a transaction for each slot, a DoMulti each. The groups
// run at once, at most MaxClusterConcurrency at a time.
func (p *Provider) do(ctx context.Context, cmds []valkey.Completed, lone []bool, tx bool) ([]reply, int) {
	groups := p.groupsOf(cmds, lone, tx)
	out := make([]reply, len(cmds))
	panics := make([]any, len(groups))

	// at most MaxClusterConcurrency workers take the groups in turn: a call with many slots never opens one
	// DoMulti for each at once
	forEachBounded(MaxClusterConcurrency, len(groups), func(grp int) {
		defer func() { panics[grp] = recover() }()

		if groups[grp].tx {
			p.transaction(ctx, cmds, groups[grp].idx, out)
		} else {
			p.plain(ctx, cmds, groups[grp].idx, out)
		}
	})

	for _, caught := range panics {
		if caught != nil {
			panic(caught) // lookup answers every lookup Unknown
		}
	}

	return out, len(groups)
}

// group is the commands of one DoMulti, by index, and whether they run in a transaction.
type group struct {
	idx []int
	tx  bool
}

// groupsOf splits the commands into the DoMulti calls of do. A group with a transaction goes to the primary as a
// whole, also with replica reads: valkey-go (v1.0.80, cluster.go _pickMulti) sends a batch with MULTI, which has no
// key slot, to one node and leaves the replica choice to the batches without it.
// TestTransactionGoesToThePrimaryAsAWhole fails if an upgrade changes that.
func (p *Provider) groupsOf(cmds []valkey.Completed, lone []bool, tx bool) []group {
	if !tx {
		return []group{{idx: allOf(len(cmds))}}
	}

	if !p.cluster {
		return []group{{idx: allOf(len(cmds)), tx: true}}
	}

	var plain, inTx []int

	for i := range cmds {
		if lone[i] {
			plain = append(plain, i)
		} else {
			inTx = append(inTx, i)
		}
	}

	var groups []group

	for _, idx := range bySlot(cmds, inTx) {
		groups = append(groups, group{idx: idx, tx: true})
	}

	if len(plain) > 0 {
		groups = append(groups, group{idx: plain})
	}

	return groups
}

// plain sends the commands at idx in one DoMulti, with no transaction, and sets their replies in out.
func (p *Provider) plain(ctx context.Context, cmds []valkey.Completed, idx []int, out []reply) {
	batch := make([]valkey.Completed, len(idx))
	for n, i := range idx {
		batch[n] = cmds[i]
	}

	results := p.client.DoMulti(ctx, batch...)
	if len(results) != len(batch) {
		p.fillAll(out, idx, ErrProtocol)

		return
	}

	for n, i := range idx {
		out[i] = replyOf(results[n])
	}
}

// transaction sends the commands at idx as MULTI, the commands, EXEC, in one DoMulti, and sets their replies in out.
// A transport error, or an error reply of EXEC itself, is the error of each command of the transaction. An EXEC reply
// that is not an array of one item for each command is an [ErrProtocol] for each command.
func (p *Provider) transaction(ctx context.Context, cmds []valkey.Completed, idx []int, out []reply) {
	builder := p.client.B()

	batch := make([]valkey.Completed, 0, len(idx)+txOverhead)
	batch = append(batch, builder.Multi().Build())

	for _, i := range idx {
		batch = append(batch, cmds[i])
	}

	batch = append(batch, builder.Exec().Build())
	results := p.client.DoMulti(ctx, batch...)

	if len(results) != len(batch) {
		p.fillAll(out, idx, ErrProtocol)

		return
	}

	for i := range results {
		if isMalformed(results[i].Error()) {
			p.fillAll(out, idx, results[i].Error())

			return
		}
	}

	// a user without MULTI: the commands ran at once and EXEC says nothing of it, so the denial is read at its own reply
	if isDenied(results[0].Error()) {
		p.fillAll(out, idx, results[0].Error())

		return
	}

	exec, err := results[len(results)-1].ToMessage()
	if err != nil {
		p.fillAll(out, idx, err) // the transport, or EXECABORT: nothing of the transaction ran

		return
	}

	items, err := exec.ToArray() // a RESP set is read as an array: valkey-go cannot tell them apart
	if err != nil || len(items) != len(idx) {
		p.fillAll(out, idx, ErrProtocol)

		return
	}

	for n, i := range idx {
		out[i] = reply{msg: items[n], err: items[n].Error()}
	}
}

// isDenied tells whether err is the reply of a store that refuses a command to this user: a permission error (NOPERM)
// or a command that the server does not know. No other error says anything of the permissions of the user.
func isDenied(err error) bool {
	reply, ok := valkey.IsValkeyErr(err)
	if !ok {
		return false
	}

	// valkey-go gives the text of an ERR reply without the ERR code
	msg := strings.TrimPrefix(reply.Error(), "ERR ")

	// EXEC refused by the ACL discards the transaction: the reply is an EXECABORT that names the NOPERM. An EXECABORT of
	// "previous errors" is a command that failed at queue time: it says nothing of EXEC.
	return strings.HasPrefix(msg, "NOPERM") || strings.HasPrefix(msg, "unknown command") ||
		strings.HasPrefix(
			msg,
			"unknown subcommand",
		) || strings.HasPrefix(msg, "EXECABORT Transaction discarded because of: NOPERM")
}

// deniedIn tells whether a reply is a refusal of a command, see [isDenied].
func deniedIn(replies []reply) bool {
	for i := range replies {
		if isDenied(replies[i].err) {
			return true
		}
	}

	return false
}

// disableTx turns the transaction off for the provider and logs one warning for the provider, the first time. The
// warning has no key, id or secret.
func (p *Provider) disableTx(ctx context.Context) {
	if !p.tx.CompareAndSwap(true, false) {
		return
	}

	p.txCheck.arm(p.now())

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
		"valkey segments: the user has no MULTI or EXEC permission (+multi +exec), so the segment lookups run "+
			"without a transaction: the existence of a set and the membership of an id are not read at one instant; "+
			"grant the permissions or set atomic to false; the relay tries again after one minute, then at twice the "+
			"wait up to 15 minutes, and goes back to the transaction when it is allowed")
}

// startRetryTx hands the try of the transaction to the background when it is off for a refusal and the time of the next
// try has come: the one caller that claims the try starts it and goes on with its own lookup at once, so that no
// evaluation waits for the try, pays its round trip or its timeout (one evaluation is one round trip). The try runs
// under the timeout of the provider, on a context that the caller cannot cancel (it ends with Shutdown), and is counted
// in [Status].TransactionTries, never in the round trips of an evaluation.
func (p *Provider) startRetryTx(ctx context.Context) {
	if p.txExplicit || p.tx.Load() || !p.txCheck.claim(p.now()) {
		return
	}

	if !p.admit() {
		p.txCheck.release()

		return
	}

	own := context.WithoutCancel(ctx) // the logger and the values of the caller, not its end

	panicguard.Go(own, "valkey segment transaction recheck", func() {
		defer p.inflight.Done()

		// the try is background work: a root span of its own, never a child of the request that claimed it; it ends
		// before the call is counted as done, so Shutdown sees it ended
		spanCtx, span := p.tracing.Background(own, tracing.ComponentSegments, "transaction recheck")
		defer span.End()

		p.retryTx(spanCtx)
	})
}

// retryTx is the try of the transaction: one lookup command in MULTI/EXEC. It is back on when the command runs; any
// other reply (a refusal, a timeout of the provider, LOADING) leaves it off until the next try. A try that ended
// because Shutdown began is no failed try: the schedule is left as it was.
func (p *Provider) retryTx(ctx context.Context) {
	defer p.txTries.Add(1)

	// a panic of the client ends the try with no answer: the claim is given back, so that the next try can run
	settled := false

	defer func() {
		if !settled {
			p.txCheck.release()
		}
	}()

	// a call that reached the transaction had a segment, so there is a probe; the first lookup probe is the command, a
	// read of the first probe otherwise
	builder := p.client.B()
	probes := p.probeCommands(&builder)
	cmd := []valkey.Completed{
		probes[max(slices.IndexFunc(probes, func(each probe) bool { return !each.snapshot }), 0)].cmd,
	}

	callCtx, cancel, heldErr := p.heldContext(ctx, cmd...)
	if heldErr != nil {
		return // no answer of the store: the deferred release leaves the schedule as it was
	}

	defer cancel()

	out := make([]reply, 1)
	p.transaction(callCtx, cmd, []int{0}, out)

	// a key of another kind (WRONGTYPE) is an answer of the command: MULTI and EXEC ran, so the permission is back
	switch {
	case out[0].err != nil && p.stopCtx.Err() != nil:
		return // the provider is stopping: the schedule stays as it was
	case out[0].err != nil && !isWrongType(out[0].err):
		settled = true

		p.txCheck.failed(p.now())

		return
	}

	settled = true

	p.txCheck.done()
	p.tx.Store(true)

	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo,
		"valkey segments: the user may run MULTI and EXEC again, so the segment lookups run in a transaction again")
}

// txOverhead is the commands of a transaction that are not the commands of the lookups: MULTI and EXEC.
const txOverhead = 2

// fillAll sets err as the reply of each command at idx.
func (*Provider) fillAll(out []reply, idx []int, err error) {
	for _, i := range idx {
		out[i] = reply{err: err}
	}
}

// allOf returns 0 to n-1.
func allOf(n int) []int {
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}

	return idx
}

// bySlot groups the indexes idx of the commands by the hash slot of their key, in the order of the first command of
// each slot. The commands of a slot keep their order.
func bySlot(cmds []valkey.Completed, idx []int) [][]int {
	var groups [][]int

	slotAt := map[uint16]int{}

	for _, i := range idx {
		slot := cmds[i].Slot()

		pos, ok := slotAt[slot]
		if !ok {
			pos = len(groups)
			slotAt[slot] = pos

			groups = append(groups, nil)
		}

		groups[pos] = append(groups[pos], i)
	}

	return groups
}

// forEachBounded calls visit for each index below count, from at most limit goroutines, and waits for them.
func forEachBounded(limit, count int, visit func(int)) {
	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)

	for range min(limit, count) {
		wg.Go(func() {
			for {
				idx := int(next.Add(1) - 1)
				if idx >= count {
					return
				}

				visit(idx)
			}
		})
	}

	wg.Wait()
}

// idsOf returns the ids of the lookups at idx.
func idsOf(lookups []segment.Lookup, idx []int) []string {
	ids := make([]string, len(idx))
	for pos, i := range idx {
		ids[pos] = lookups[i].ID
	}

	return ids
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
		}

		*obs = Observation{Lookups: len(lookups), Unknown: len(lookups), Failure: ClassUnavailable}
		err = &LookupError{Class: ClassUnavailable, Failed: len(lookups), Total: len(lookups)}
	}()

	steps := p.plan(lookups, obs)
	if len(steps) == 0 {
		obs.Unknown = len(lookups)

		return nil
	}

	ctxErr := ctx.Err()
	if ctxErr != nil {
		obs.Unknown = len(lookups)
		obs.Failure = ClassCanceled

		return &LookupError{Class: obs.Failure, CallerDeadline: redisproto.CallerDeadline(ctxErr),
			Failed: len(lookups), Total: len(lookups)}
	}

	cmds := p.commands(lookups, steps)

	callCtx, cancel := p.callContextFor(ctx, bound)
	defer cancel()

	p.startRetryTx(ctx)

	wasTx := p.tx.Load()
	replies, trips := p.do(callCtx, cmds, loneOf(steps), wasTx)

	// a user that may not run MULTI or EXEC, when Atomic was not set: the call runs again without a transaction, so
	// that no evaluation fails for it (a command is sent once: the commands are built again)
	if wasTx && !p.txExplicit && deniedIn(replies) {
		p.disableTx(ctx)

		var again int

		replies, again = p.do(callCtx, p.commands(lookups, steps), loneOf(steps), false)
		trips += again
	}

	obs.RoundTrips = trips

	res := newResult(ctx, callCtx, p.closed.Load())
	res.read(lookups, steps, replies)

	obs.Answered = res.answered
	obs.Unknown = len(lookups) - res.answered

	if res.failed == 0 {
		return nil
	}

	obs.Failure = res.class

	return &LookupError{Class: res.class, CallerDeadline: res.callerDeadline(res.class), Failed: res.failed,
		Total: len(lookups)}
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
	return p.callContextFor(ctx, p.timeout)
}

// callContextFor is [Provider.callContext] with a bound of its own: what is left of the timeout of the provider.
func (p *Provider) callContextFor(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	callCtx, cancel := context.WithTimeout(ctx, bound)
	stop := context.AfterFunc(p.stopCtx, cancel)

	return callCtx, func() {
		stop()
		cancel()
	}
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

// reviveGap is the least time between the end of one reconnect and the start of the next: a store that refuses the
// connection at once is tried about four times a second, not once for each lookup that fails.
const reviveGap = 250 * time.Millisecond

// reviveAfterFailures is the number of lookups in a row that fail for a store that does not answer, before the first
// reconnect: one is a slow answer or a cut that the next lookup opens again by itself, two are a connection that the
// lookups cannot open (a reconnect also puts a second command on the connection, which makes valkey-go start its
// background pipelining, so a store that merely timed out once gets none).
const reviveAfterFailures = 2

// reviveAfter makes the client open a lost connection under the connect timeout instead of the lookup timeout.
// valkey-go opens a lost connection inside the first command that needs one and runs the whole handshake (dial, TLS,
// login) under the context of that command. With a lookup timeout shorter than the handshake (10 ms against a TLS
// login to a managed store) every lookup cancelled the handshake of the one before, and the store stayed down for ever
// although it was up. A lookup that failed for a store that did not answer in time or was unreachable therefore starts
// one reconnect in the background: the same lookups again, so that the same kind of connection is opened that the
// lookups use (the shared one, or a pooled one for a transaction), under the connect timeout and on a context that
// the caller cannot cancel. The next lookups find the connection or wait for the one that is opening, and end at their
// own timeout. One reconnect runs at a time, at least reviveGap after the last one ended, and it ends with Shutdown.
func (p *Provider) reviveAfter(ctx context.Context, lookups []segment.Lookup, failure Class) {
	if failure == ClassNone {
		p.revive.streak.Store(0)

		return
	}

	if failure != ClassTimeout && failure != ClassUnavailable {
		return
	}

	if p.revive.streak.Add(1) < reviveAfterFailures {
		return
	}

	run := &revival{done: make(chan struct{})}
	if !p.revive.run.CompareAndSwap(nil, run) {
		return
	}

	// a reconnect that ended between the check of the gap and the claim: the gap has not passed, give the claim back
	if last := p.revive.end.Load(); last != 0 && int64(p.now().Sub(p.revive.epoch)) < last+int64(reviveGap) {
		p.revive.run.Store(nil)
		close(run.done)

		return
	}

	p.scopeReconnect(run, lookups)

	p.inflight.Add() // the call that starts it is in flight still: Shutdown waits for the reconnect, which ends with it

	again := slices.Clone(lookups)                           // the caller owns the slice once Contains returns
	own := logctx.With(context.WithoutCancel(ctx), p.logger) // the logger of the relay when there is one

	panicguard.Go(own, "valkey segment reconnect", func() {
		defer p.inflight.Done()
		defer p.endRevival(run)

		// background work: a root span of its own, never a child of the request that started it
		spanCtx, span := p.tracing.Background(own, tracing.ComponentSegments, "reconnect")
		defer span.End()

		p.reconnect(spanCtx, run, again)
	})
}

// reconnectState is what the provider keeps for its reconnect, see reviveAfter.
type reconnectState struct {
	// stop is closed when Shutdown begins: a reconnect in flight ends then.
	stop chan struct{}
	// run is the reconnect that runs, nil when none does: one at a time.
	run atomic.Pointer[revival]
	// epoch is the zero of end; end is the end of the last reconnect in nanoseconds since epoch, zero for none yet.
	epoch time.Time
	end   atomic.Int64
	// bound is the time that one reconnect may take (the connect timeout).
	bound time.Duration
	// streak is the number of lookups in a row that failed for a store that did not answer.
	streak   atomic.Uint32
	stopOnce sync.Once
}

// revival is one reconnect in flight; done is closed when it has ended.
type revival struct {
	done chan struct{}
	// down is the shards whose connection the reconnect opens again, nil for every shard (not a cluster, or the shards
	// are not known): the calls of the other shards do not wait for it.
	down atomic.Pointer[downShards]
}

// endRevival ends the reconnect: the time of its end starts the gap, then the lookups that wait for it go on.
func (p *Provider) endRevival(run *revival) {
	p.revive.end.Store(int64(p.now().Sub(p.revive.epoch)) + 1)
	p.revive.run.Store(nil)
	close(run.done)
}

// awaitReconnect is [Provider.holdBack] for the commands of a lookup call; a lookup that the wait cannot let go on in
// time ends as a timeout.
func (p *Provider) awaitReconnect(
	ctx context.Context,
	lookups []segment.Lookup,
	obs *Observation,
) (time.Duration, error) {
	if p.revive.run.Load() == nil {
		return p.timeout, nil
	}

	// a call that needs no store operation (an unknown segment, an id that is too long or empty) has nothing to wait for
	steps := p.plan(lookups, &Observation{})
	if len(steps) == 0 {
		return p.timeout, nil
	}

	left, end := p.holdBack(ctx, p.commands(lookups, steps))

	switch end {
	case heldNot:
		return left, nil
	case heldStopped:
		obs.Unknown, obs.Failure = len(lookups), ClassCanceled

		return 0, &LookupError{Class: ClassCanceled, Failed: len(lookups), Total: len(lookups)}
	case heldTimeout:
	}

	obs.Unknown, obs.Failure = len(lookups), ClassTimeout

	return 0, &LookupError{Class: ClassTimeout, Failed: len(lookups), Total: len(lookups)}
}

// reconnect sends the commands of a call under the connect timeout, and drops the answers: the call is the means to
// open the connection that a lookup of the same shape needs. It counts the reconnect and writes one line when it starts
// and one when it ends: it runs one at a time and at least reviveGap apart, so a store that stays down writes about
// four lines of each a second at most while it is down (see the metric of the reconnects for the rate).
func (p *Provider) reconnect(ctx context.Context, run *revival, lookups []segment.Lookup) {
	log := logctx.From(ctx)
	started := clock.Start()

	p.reconnects.started.Add(1)
	log.LogAttrs(ctx, slog.LevelInfo, "segment store: opening the lost connection again",
		slog.Duration("bound", p.revive.bound))

	if p.reconnectLoop(ctx, run, lookups) {
		p.reconnects.succeeded.Add(1)
		p.loadShards(ctx) // the cluster may have moved while the shard was down
		log.LogAttrs(ctx, slog.LevelInfo, "segment store: the connection is open again",
			slog.Duration("took", clock.Since(started)))

		return
	}

	p.reconnects.failed.Add(1)
	log.LogAttrs(ctx, slog.LevelInfo, "segment store: the connection could not be opened again",
		slog.Duration("took", clock.Since(started)))
}

// reconnectLoop sends the call until the store answers it or the connect timeout ends, and reports whether it answered.
func (p *Provider) reconnectLoop(ctx context.Context, run *revival, lookups []segment.Lookup) bool {
	reconnectCtx, cancel := context.WithTimeout(ctx, p.revive.bound)
	defer cancel()

	go func() {
		select {
		case <-p.revive.stop:
			cancel()
		case <-reconnectCtx.Done():
		}
	}()

	steps := p.plan(lookups, &Observation{})
	if len(steps) == 0 {
		return false
	}

	for {
		cmds := p.commands(lookups, steps)

		replies, _ := p.do(reconnectCtx, cmds, loneOf(steps), p.tx.Load())
		if !connectionFailed(replies) {
			return true
		}

		p.narrowReconnect(run, cmds, replies)

		// the call joined a dial that a lookup had started and that ended at the shorter deadline of that lookup, or
		// the store refused: try again after the gap, until the connect timeout ends the reconnect
		if poller.Wait(reconnectCtx, reviveGap, nil) != nil {
			return false
		}
	}
}

// ReconnectStats counts the background reconnects of the providers that share it. The zero value is ready.
type ReconnectStats struct {
	started, succeeded, failed atomic.Uint64
}

// Snapshot returns the counts.
func (s *ReconnectStats) Snapshot() segment.Reconnects {
	return segment.Reconnects{Started: s.started.Load(), Succeeded: s.succeeded.Load(), Failed: s.failed.Load()}
}

// connectionFailed reports whether a reply is an error of the connection, not an answer of the store: the connection
// is not open yet.
func connectionFailed(replies []reply) bool {
	return slices.ContainsFunc(replies, func(rep reply) bool {
		if rep.err == nil {
			return false
		}

		_, answered := valkey.IsValkeyErr(rep.err)

		return !answered
	})
}
