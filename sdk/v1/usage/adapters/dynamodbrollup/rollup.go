// Package dynamodbrollup is the writer side of the DynamoDB usage adapters: a [Roller] folds the closed buckets of the
// usage table that the relay's dynamodb exporter writes into one aggregate item for each shard of a bucket, so that
// the reader (package dynamodbstore) answers a flag of a closed bucket from one small item. The roll-up only adds
// aggregates and markers: it never changes or deletes a packed item, and several rollers (in several regions, at
// once) may fold the same bucket.
//
// Use: `roller, err := dynamodbrollup.New(client, dynamodbrollup.WithTable("semaphore_usage"))`, then
// `roller.RollUp(ctx, &dynamodbrollup.RollUpOptions{From: from, FlagSets: sets})` on a schedule. The client needs
// dynamodb:Query, dynamodb:BatchGetItem, dynamodb:BatchWriteItem and dynamodb:UpdateItem on the table; the roller
// never closes it and adds no spans (the caller's client carries the instrumentation).
package dynamodbrollup

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/dynamoitems"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

type item = dynamoitems.Item

// The codes of the answers of the service that are about the items of one bucket.
const (
	codeValidation     = "ValidationException"
	codeItemCollection = "ItemCollectionSizeLimitExceededException"
)

// retainFloor is the time that a marker and its aggregates outlive the rounds that look at the bucket.
const retainFloor = 24 * time.Hour

// putChunk is the most puts of one BatchWriteItem (the limit of DynamoDB).
const putChunk = 25

var (
	// ErrNoFlagSets is returned by [Roller.RollUp] when the options name no flag set: this version does not discover
	// them (the caller names them).
	ErrNoFlagSets = errors.New("usage: roll-up needs the flag sets to fold")
	// ErrInvalidFlagSet is returned by [Roller.RollUp] for a flag set name that cannot be stored (not UTF-8 or over 1,024
	// bytes), before anything is folded.
	ErrInvalidFlagSet = errors.New("usage: roll-up: a flag set name cannot be stored")
	// ErrNilClient is returned by [New] when the client is nil.
	ErrNilClient = errors.New("usage: nil dynamodb client for the roll-up")
	// ErrInvalidTable is returned by [New] for a table name that DynamoDB does not accept: 3 to 255 characters of A-Z,
	// a-z, 0-9, _, - and dot.
	ErrInvalidTable = errors.New("usage: the table name is not 3 to 255 characters of A-Z, a-z, 0-9, _, - and dot")
)

// Client is what the roll-up needs of the DynamoDB client: Query and BatchGetItem for the reads, BatchWriteItem (the
// shard aggregates) and UpdateItem (the marker, which a lower pass must not overwrite). [*dynamodb.Client] is one.
type Client interface {
	Query(
		ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.QueryOutput, error)
	BatchGetItem(
		ctx context.Context, params *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
	UpdateItem(
		ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.UpdateItemOutput, error)
	BatchWriteItem(
		ctx context.Context, params *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.BatchWriteItemOutput, error)
}

var _ Client = (*dynamodb.Client)(nil)

// DefaultTable is the table of [New] for an empty name: the one that the exporter writes by default.
const DefaultTable = dynamoschema.DefaultTable

type config struct {
	now            func() time.Time
	table          string
	requestTimeout time.Duration
}

// Option changes how [New] builds the roller.
type Option func(*config)

// WithTable sets the table of the exporter (the default is [DefaultTable]); a name that DynamoDB does not accept is
// [ErrInvalidTable] from [New].
func WithTable(table string) Option { return func(c *config) { c.table = table } }

// WithNow sets the clock that tells which buckets are old enough to fold and which items have expired. It exists for
// tests and for replaying a past run; the default is the real clock ([time.Now]). A nil function keeps the default.
func WithNow(now func() time.Time) Option {
	return func(c *config) {
		if now != nil {
			c.now = now
		}
	}
}

// WithRequestTimeout gives each call of the roller to DynamoDB (one Query, one BatchGetItem, one BatchWriteItem or one
// UpdateItem, with the retries of the client) a deadline of its own, while the fold as a whole stays unbounded (a big
// fold is a few hundred calls). Without it a call whose response stalls after the headers holds the caller until its
// context ends. Zero or less sets no bound.
func WithRequestTimeout(timeout time.Duration) Option {
	return func(c *config) { c.requestTimeout = max(timeout, 0) }
}

// RollUpOptions say what one call of [Roller.RollUp] folds.
type RollUpOptions struct {
	// From and Until are the window of the buckets that are folded: a bucket is in it when it starts at or after From
	// and before Until (Until zero means now). From is required: it is what keeps the call from looking at every
	// bucket there ever was.
	From, Until time.Time
	// FlagSets are the flag sets to fold (required: nothing here lists the flag sets of a table).
	FlagSets []string
	// Kinds are the bucket kinds, [store.Hour] and [store.Day]; empty means both.
	Kinds []store.Granularity
	// Force folds each bucket of the window as the pass that is due says, whatever its marker says (even one that is
	// confirmed): the remedy for a replication outage longer than an hour (the confirm delay).
	Force bool
}

// RollUpReport is what one call of [Roller.RollUp] did.
type RollUpReport struct {
	// BucketsFolded is the number of buckets that got a marker (or a new one); BucketsFinal how many of them got the
	// final one; BucketsDone those that were final already and cost one read; BucketsWaiting those in the window that
	// are too young for a first pass.
	BucketsFolded, BucketsFinal, BucketsDone, BucketsWaiting int
	// ShardsFolded is the number of shards whose aggregates were written, ShardsSkipped those that needed nothing
	// (the same packed items as the last fold saw, or no counts at all).
	ShardsFolded, ShardsSkipped int
	// ItemsWritten is the number of items written (shard aggregates and markers).
	ItemsWritten int
	// Reads is the number of reads: one for each marker read, each Query of a partition (whatever its pages) and each
	// BatchGetItem of the marker, Writes the number of BatchWriteItem calls that were sent (a failed one included).
	Reads, Writes int
}

// Roller folds the closed buckets of the table of the exporter into aggregates, so that the reader adapter
// (package dynamodbstore) reads a flag of
// a closed bucket from one small item. It is safe for concurrent use when the client is, and several rollers (in
// several regions, at once) may fold the same bucket: a fold is a pure function of the packed items it finds, writes
// absolute values, and never changes or deletes a packed item.
type Roller struct {
	client Client
	items  dynamoitems.Reader
}

// New returns the roller on the caller's client for the table of the exporter ([WithTable], the default is
// [DefaultTable]). A nil client is [ErrNilClient] and a table name that DynamoDB does not accept is [ErrInvalidTable];
// both are reported here, not at the first call. The options are [WithTable], [WithNow] and [WithRequestTimeout].
func New(client Client, opts ...Option) (*Roller, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	cfg := config{now: time.Now, table: DefaultTable}

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if cfg.table == "" {
		cfg.table = DefaultTable
	}

	if !dynamoitems.ValidTable(cfg.table) {
		return nil, ErrInvalidTable
	}

	if cfg.requestTimeout > 0 {
		client = boundedClient{client: client, timeout: cfg.requestTimeout}
	}

	return &Roller{client: client, items: dynamoitems.Reader{Client: client, Now: cfg.now, Table: cfg.table}}, nil
}

// counters is the calls of one RollUp, safe for the parallel shards.
type counters struct {
	report RollUpReport
	mu     sync.Mutex
}

func (c *counters) add(change func(*RollUpReport)) {
	c.mu.Lock()
	defer c.mu.Unlock()

	change(&c.report)
}

// RollUp folds the buckets of the options that are old enough: one whose first pass is due (every writer has sealed
// it and what they wrote has reached every region) and that is not final yet. The first passes run from that time
// and the final one later (after the age cap of a writer, the seal delay and a replication margin); in between, a
// count that a writer wrote late is not in the aggregate until the next pass (a pass repeats only the shards whose
// packed items changed). A bucket that failed leaves no marker and the next call redoes what is missing. The options
// are a pointer because the struct is large, and must not be nil.
//
// Errors: [ErrNoFlagSets], [ErrInvalidFlagSet], [store.ErrInvalidPeriod] (From is zero or not before Until),
// [store.ErrInvalidGranularity] (a kind that is not hour or day), or a failure of the service with the report of what
// was done before it (the class is [store.ErrUnavailable], [store.ErrReplied] or [store.ErrUnexpectedReply], and the
// end of the context passes through).
func (r *Roller) RollUp(ctx context.Context, opts *RollUpOptions) (RollUpReport, error) {
	if len(opts.FlagSets) == 0 {
		return RollUpReport{}, wrap("roll-up", ErrNoFlagSets)
	}

	invalid := opts.check()
	if invalid != nil {
		return RollUpReport{}, wrap("roll-up", invalid)
	}

	now := r.items.Instant()
	until := opts.Until

	if until.IsZero() {
		until = time.Unix(now, 0)
	}

	if opts.From.IsZero() || !opts.From.Before(until) {
		return RollUpReport{}, wrap("roll-up", store.ErrInvalidPeriod)
	}

	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = []store.Granularity{store.Hour, store.Day}
	}

	run := &counters{}

	var failed error

	for _, name := range opts.FlagSets {
		for _, res := range kinds {
			skipped, err := r.kind(ctx, run, name, res, opts, until, now)
			failed = errors.Join(failed, skipped)

			if err != nil {
				return run.report, wrap("roll-up", errors.Join(failed, err))
			}
		}
	}

	if failed != nil {
		return run.report, wrap("roll-up", failed)
	}

	return run.report, nil
}

// check refuses the options that name a flag set that cannot be stored or a kind that is neither hour nor day, before
// anything is folded.
func (o *RollUpOptions) check() error {
	for i, name := range o.FlagSets {
		if !dynamoschema.HoldableSet(name) {
			return fmt.Errorf("%w: flag set %d of %d", ErrInvalidFlagSet, i+1, len(o.FlagSets))
		}
	}

	for _, res := range o.Kinds {
		if res != store.Hour && res != store.Day {
			return store.ErrInvalidGranularity
		}
	}

	return nil
}

// itemFailure is an answer of the service that is about the items of one bucket (a request it refuses as invalid, or an
// item collection that is too big) and not about the run: the next bucket may go through. Anything else (no route,
// access denied, throttling, a table that is missing, the end of the context) stops the run.
func itemFailure(err error) bool {
	code, replied := store.ReplyCode(err)

	return replied && (code == codeValidation || code == codeItemCollection)
}

// Marker is what the passes of the roll-up left on a bucket: Found says that some pass folded it, Pass is the number
// of the last pass that did (1 first, 2 second, 3 final, 4 confirm), Final that the final pass ran
// and Confirmed that the confirm pass did (nothing folds the bucket after it). It is the bookkeeping of the relays that
// run the roll-up, and no read of counts uses it: a reader trusts one shard aggregate at a time. At is when the marker
// was written.
type Marker struct {
	At        time.Time
	Pass      int64
	Found     bool
	Final     bool
	Confirmed bool
	// Unread is true when the read of this marker failed (the answer says nothing about the bucket): the other
	// markers of the same call are right. It is set only together with the error of [Roller.Markers] and
	// [Roller.PeekMarkers].
	Unread bool
}

// BucketRef names one bucket: its flag set, its kind and its start.
type BucketRef struct {
	Start   time.Time
	FlagSet string
	Kind    store.Granularity
}

// Markers reads the markers of the buckets, strongly consistently, in batches of up to 100 keys (BatchGetItem); the
// answer is in the order of the buckets. A call has no bound as a whole (see [WithRequestTimeout] for each request).
//
// Errors: [store.ErrInvalidGranularity] or [store.ErrInvalidPeriod] for a bucket that cannot exist, or a failure of the
// service (the markers that were read are returned too, and Unread is set on those that were not).
func (r *Roller) Markers(ctx context.Context, refs []BucketRef) ([]Marker, error) {
	return r.readMarkers(ctx, refs, true)
}

// PeekMarkers is [Roller.Markers] with eventually consistent reads (half the read units). It is how a caller learns
// which buckets may need a pass before it spends the reads of one: a marker that has not reached the replica yet only
// delays the answer by a round, or costs one claim that finds the bucket folded (the fold reads the marker strongly).
//
// Errors: those of [Roller.Markers].
func (r *Roller) PeekMarkers(ctx context.Context, refs []BucketRef) ([]Marker, error) {
	return r.readMarkers(ctx, refs, false)
}

func (r *Roller) readMarkers(ctx context.Context, refs []BucketRef, consistent bool) ([]Marker, error) {
	out := make([]Marker, len(refs))
	keys := make([]item, 0, len(refs))
	byPartition := make(map[string][]int, len(refs))

	for i, ref := range refs {
		if ref.Kind != store.Hour && ref.Kind != store.Day {
			return nil, wrap("marker", store.ErrInvalidGranularity)
		}

		if !dynamoschema.HoldableSet(ref.FlagSet) {
			return nil, wrap("marker", store.ErrInvalidPeriod)
		}

		partition := dynamoitems.AggregateOf(ref.Kind, ref.FlagSet, ref.Start.UTC())
		if _, seen := byPartition[partition]; !seen {
			keys = append(keys, dynamoitems.KeyOf(partition, dynamoschema.MarkerSK))
		}

		byPartition[partition] = append(byPartition[partition], i)
	}

	now := r.items.Instant()

	reads := &markerReads{out: out, byPartition: byPartition, now: now}

	var tasks []func(context.Context) error

	for chunk := range dynamoitems.ChunksOf(keys) {
		tasks = append(tasks, func(ctx context.Context) error {
			reads.chunk(ctx, r.items, chunk, consistent)

			return nil
		})
	}

	err := dynamoitems.RunAll(ctx, tasks)
	if err != nil {
		return nil, wrap("marker", err)
	}

	if ctx.Err() != nil {
		return nil, wrap("marker", ctx.Err())
	}

	if reads.failure != nil {
		return out, wrap("marker", reads.failure)
	}

	return out, nil
}

// markerReads collects what the parallel reads of marker chunks find.
type markerReads struct {
	failure     error
	byPartition map[string][]int
	out         []Marker
	mu          sync.Mutex
	now         int64
}

func (m *markerReads) take(held item) {
	partition, _ := dynamoitems.Text(held, dynamoschema.AttrPK)

	if dynamoitems.Live(held, m.now) {
		for _, pos := range m.byPartition[partition] {
			m.out[pos] = markerOf(held)
		}
	}
}

// chunk reads one chunk of keys. A chunk that fails is read again key by key, so that one key that stays unprocessed
// (or is refused) fails only its own buckets: the others keep their answers and the caller goes on with them.
func (m *markerReads) chunk(ctx context.Context, from dynamoitems.Reader, keys []item, consistent bool) {
	if from.GetChunk(ctx, keys, consistent, m.take) == nil {
		return
	}

	for _, key := range keys {
		err := from.GetChunk(ctx, []item{key}, consistent, m.take)
		if err == nil {
			continue
		}

		partition, _ := dynamoitems.Text(key, dynamoschema.AttrPK)

		m.mu.Lock()

		m.failure = cmp.Or(m.failure, err)

		for _, pos := range m.byPartition[partition] {
			m.out[pos] = Marker{Unread: true}
		}

		m.mu.Unlock()
	}
}

// markerOf reads the marker attributes of an item.
func markerOf(held item) Marker {
	at, _ := dynamoitems.Number(held, dynamoschema.AttrAt)
	pass, _ := dynamoitems.Number(held, dynamoschema.AttrPass)

	return Marker{
		Found: true, Pass: pass, At: time.Unix(at, 0).UTC(),
		Final:     boolean(held, dynamoschema.AttrFinal),
		Confirmed: boolean(held, dynamoschema.AttrConfirmed),
	}
}

func boolean(held item, name string) bool {
	flag, ok := held[name].(*types.AttributeValueMemberBOOL)

	return ok && flag != nil && flag.Value
}

// kind folds the buckets of one kind of the window. A bucket that fails for a reason of its own items (see
// [itemFailure]) is left without a marker and the next bucket is tried: its error comes back as the first result, and
// the second one is an error that stops the run (the context ended, or a failure of the service or the route).
func (r *Roller) kind(
	ctx context.Context,
	run *counters,
	set string,
	res store.Granularity,
	opts *RollUpOptions,
	until time.Time,
	now int64,
) (error, error) {
	first, last := res.Align(opts.From, until)
	if first.Before(opts.From) {
		first = first.Add(res.Step())
	}

	var skipped error

	for start := first; start.Before(last); start = start.Add(res.Step()) {
		if ctx.Err() != nil {
			return skipped, dynamoitems.Reduced(ctx.Err())
		}

		err := r.bucket(ctx, run, folding{set: set, res: res, start: start, now: now, force: opts.Force})

		switch {
		case err == nil:
		case itemFailure(err):
			skipped = errors.Join(skipped, err)
		default:
			return skipped, err
		}
	}

	return skipped, nil
}

// folding names one bucket of one pass.
type folding struct {
	start time.Time
	set   string
	res   store.Granularity
	now   int64
	force bool
}

func (f folding) end() time.Time { return f.start.Add(f.res.Step()) }

// retainUntil is the least expiry (Unix seconds) of an aggregate and of a marker: it does not depend on the packed
// items, so that a bucket with none (an empty one, or one whose items have expired) still keeps its marker for as long
// as rounds look at it ([dynamoschema.RollUpHorizon] after its end, and a day more), however late the fold runs. The
// marker and every aggregate share it, so that neither outlives the other by more than the retention of the packed
// items.
func (f folding) retainUntil() int64 {
	endSec := f.end().Add(dynamoschema.RollUpHorizon + retainFloor).Unix()

	return max(endSec, f.now+int64(retainFloor/time.Second))
}

func (f folding) aggregate() string { return dynamoitems.AggregateOf(f.res, f.set, f.start) }

// bucket folds one bucket with the highest pass that is due: the marker is written only when every shard is.
func (r *Roller) bucket(ctx context.Context, run *counters, fold folding) error {
	pass := dynamoschema.PassDue(fold.end(), time.Unix(fold.now, 0))
	if pass == 0 {
		run.add(func(rep *RollUpReport) { rep.BucketsWaiting++ })

		return nil
	}

	run.add(func(rep *RollUpReport) { rep.Reads++ })

	last, err := r.Markers(ctx, []BucketRef{{FlagSet: fold.set, Kind: fold.res, Start: fold.start}})
	if err != nil {
		return err
	}

	if !fold.force && last[0].Found && last[0].Pass >= int64(pass) {
		run.add(func(rep *RollUpReport) { rep.BucketsDone++ })

		return nil
	}

	stored, err := r.readStored(ctx, run, fold)
	if err != nil {
		return err
	}

	legacy, errLegacy := r.readLegacy(ctx, run, fold)
	if errLegacy != nil {
		return errLegacy
	}

	plans := make([]shardPlan, dynamoschema.Shards)
	tasks := make([]func(context.Context) error, 0, dynamoschema.Shards)

	for i, shard := range dynamoschema.ShardNames() {
		tasks = append(tasks, func(ctx context.Context) error {
			plan, errShard := r.shard(ctx, run, fold, shard, stored[shard], legacy[shard])
			plans[i] = plan

			return errShard
		})
	}

	err = dynamoitems.RunAll(ctx, tasks)
	if err != nil {
		return wrapped(err)
	}

	newest, err := r.writePlans(ctx, run, fold, pass, plans)
	if err != nil {
		return err
	}

	return r.writeMarker(ctx, run, fold, pass, newest)
}

// readStored reads what each shard of the bucket has stored: one Query of the aggregate partition. Every pass compares
// its sums with it, so a pass is self-correcting whatever region or pass wrote the aggregates.
func (r *Roller) readStored(
	ctx context.Context,
	run *counters,
	fold folding,
) (map[string]dynamoitems.ShardParts, error) {
	aggs := dynamoitems.NewAggregates()
	partition := fold.aggregate()

	aggs.Track(0, partition)
	run.add(func(rep *RollUpReport) { rep.Reads++ })

	each := aggs.Collect(fold.now)
	err := r.items.QueryAll(ctx, r.items.PartitionQuery(partition, fold.now), func(held item) bool {
		each(held)

		return true
	})

	return aggs.ByPos[0], wrapped(err)
}

// legacyShard is the shared items of earlier versions of one shard: the total of each flag and the latest expiry.
type legacyShard struct {
	counts map[string]int64
	expire int64
}

// readLegacy reads the shared partition of earlier versions once and sorts it into the shards.
func (r *Roller) readLegacy(ctx context.Context, run *counters, fold folding) (map[string]*legacyShard, error) {
	out := map[string]*legacyShard{}
	partition := dynamoitems.LegacyOf(fold.res, fold.set, fold.start)

	run.add(func(rep *RollUpReport) { rep.Reads++ })

	err := r.items.QueryAll(ctx, r.items.PartitionQuery(partition, fold.now), func(held item) bool {
		got, ok := dynamoitems.ReadBucket(held, partition, fold.now)
		if !ok {
			return true
		}

		shard := dynamoschema.Shard(got.Flag)

		into := out[shard]
		if into == nil {
			into = &legacyShard{counts: map[string]int64{}}
			out[shard] = into
		}

		into.counts[got.Flag] += got.N

		expires, _ := dynamoitems.Number(held, dynamoschema.AttrExp)
		into.expire = max(into.expire, expires)

		return true
	})

	return out, wrapped(err)
}

// shardPlan is what one shard of one pass found: the totals the shard aggregate must hold, the expiry it must have,
// and whether it has to be written (what is stored differs, is not a whole answer, or is missing).
type shardPlan struct {
	totals map[string]int64
	shard  string
	expire int64
	write  bool
	stored bool
}

// shard computes one shard: the packed items are read and summed (with the shared items of earlier versions) and
// merged with what is stored: a flag takes the greater of the two (a sum never legitimately goes down: packed items
// expire, and a replica may lag), and a flag that is stored and no longer computable stays. Nothing is deleted.
func (r *Roller) shard(
	ctx context.Context, run *counters, fold folding, shard string, held dynamoitems.ShardParts, legacy *legacyShard,
) (shardPlan, error) {
	partition := dynamoitems.PartitionOf(fold.res, fold.set, fold.start, shard)
	sums := map[string]int64{}
	expire := fold.retainUntil()

	run.add(func(rep *RollUpReport) { rep.Reads++ })

	err := r.items.QueryAll(ctx, r.items.PartitionQuery(partition, fold.now), func(item item) bool {
		for flag, count := range dynamoitems.ReadPacked(item, partition, fold.now) {
			sums[flag] += count
		}

		if _, ok := item[dynamoschema.AttrCounts]; ok {
			expires, _ := dynamoitems.Number(item, dynamoschema.AttrExp)
			expire = max(expire, expires)
		}

		return true
	})
	if err != nil {
		return shardPlan{}, wrapped(err)
	}

	if legacy != nil {
		for flag, count := range legacy.counts {
			sums[flag] += count
		}

		expire = max(expire, legacy.expire)
	}

	totals := map[string]int64{}

	for _, part := range held {
		for flag, count := range part.Counts {
			totals[flag] = max(totals[flag], count)
		}

		expire = max(expire, part.Exp)
	}

	for flag, sum := range sums {
		totals[flag] = max(totals[flag], sum)
	}

	whole, complete := held.Complete()

	return shardPlan{
		shard: shard, totals: totals, expire: expire, stored: len(held) > 0,
		write: !complete || !maps.Equal(whole, totals) || held.ExpiresBefore(expire),
	}, nil
}

// writePlans writes the aggregate items of the shards that need it, in chunks of one BatchWriteItem each, and returns
// the newest expiry. A bucket with no count at all has no aggregate item (its shards are empty, the reads of them are
// cheap); one with any count has an item for every shard, even an empty one, so that a whole-set read asks the packed
// items for no shard.
func (r *Roller) writePlans(
	ctx context.Context, run *counters, fold folding, pass int, plans []shardPlan,
) (int64, error) {
	hasData := slices.ContainsFunc(plans, func(plan shardPlan) bool { return len(plan.totals) > 0 })
	newest := fold.retainUntil()

	var puts []item

	folded := 0

	for _, plan := range plans {
		newest = max(newest, plan.expire)

		if !plan.write || (!hasData && !plan.stored) {
			run.add(func(rep *RollUpReport) { rep.ShardsSkipped++ })

			continue
		}

		puts = append(puts, r.shardItems(fold, pass, plan)...)
		folded++
	}

	err := r.put(ctx, run, puts)
	if err != nil {
		return newest, err
	}

	// a shard counts as folded when every one of its parts was accepted: the call that fails counts none
	run.add(func(rep *RollUpReport) { rep.ShardsFolded += folded })

	return newest, nil
}

// shardItems are the items of one shard aggregate: one, or more when the totals do not fit the size budget; all of one
// write carry the same pass, time and number of parts.
//
// The shard writes are not conditional, and that is safe. A fold that read its packed items and stored aggregates, was
// slow, and writes after a newer fold has written higher totals can lower them: but every fold writes max(stored,
// computed) per flag, the packed items are still there (the retention of a bucket is longer than the age of its last
// pass), the passes are hours apart and a fold takes minutes under a claim, so the next pass computes the higher number
// again and takes the maximum with what it finds. A condition on the local replica would not fence the other regions
// (a global table resolves a conflict between regions by the last write, whatever the condition said where it was
// made), and would need one PutItem for each shard instead of one BatchWriteItem for 25. The part items of one write
// carry one [dynamoschema.AttrGen], and a reader uses a shard only when parts 0..parts-1 all carry the one of part 0:
// a part left behind by an older write (another part count) is never read as part of the answer.
func (r *Roller) shardItems(fold folding, pass int, plan shardPlan) []item {
	parts := dynamoschema.SplitTotals(plan.totals)
	out := make([]item, len(parts))
	wrote := r.items.Instant()
	gen := rand.Text()

	for i, part := range parts {
		totals := make(map[string]types.AttributeValue, len(part))
		for flag, count := range part {
			totals[flag] = dynamoitems.NumAttr(count)
		}

		out[i] = item{
			dynamoschema.AttrPK: dynamoitems.StrAttr(
				fold.aggregate(),
			),
			dynamoschema.AttrSK:     dynamoitems.StrAttr(dynamoschema.AggShardSK(plan.shard, i)),
			dynamoschema.AttrCounts: &types.AttributeValueMemberM{Value: totals},
			dynamoschema.AttrPass:   dynamoitems.NumAttr(int64(pass)),
			dynamoschema.AttrAt:     dynamoitems.NumAttr(wrote),
			dynamoschema.AttrGen:    dynamoitems.StrAttr(gen),
			dynamoschema.AttrParts:  dynamoitems.NumAttr(int64(len(parts))),
			dynamoschema.AttrExp:    dynamoitems.NumAttr(plan.expire),
		}
	}

	return out
}

// writeMarker writes the marker, last: it is the bookkeeping of the relays (which pass ran), and no read of counts
// depends on it. The write is conditional on the replica it goes to: a marker never replaces one of a higher pass
// there. Across regions the order of two markers is last writer wins, so a slow lower pass can still leave a lower
// marker: that only costs a further fold.
func (r *Roller) writeMarker(ctx context.Context, run *counters, fold folding, pass int, expire int64) error {
	_, err := r.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(r.items.Table),
		Key:       dynamoitems.KeyOf(fold.aggregate(), dynamoschema.MarkerSK),
		UpdateExpression: aws.String(
			"SET #at = :at, #pass = :pass, #final = :final, #confirmed = :confirmed, #exp = :exp"),
		ConditionExpression: aws.String("attribute_not_exists(#pass) OR #pass <= :pass"),
		ExpressionAttributeNames: map[string]string{
			"#at": dynamoschema.AttrAt, "#pass": dynamoschema.AttrPass, "#final": dynamoschema.AttrFinal,
			"#confirmed": dynamoschema.AttrConfirmed, "#exp": dynamoschema.AttrExp,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":at": dynamoitems.NumAttr(r.items.Instant()), ":pass": dynamoitems.NumAttr(int64(pass)),
			":final":     &types.AttributeValueMemberBOOL{Value: pass >= dynamoschema.PassFinal},
			":confirmed": &types.AttributeValueMemberBOOL{Value: pass >= dynamoschema.PassConfirm},
			":exp":       dynamoitems.NumAttr(max(expire, fold.retainUntil())),
		},
	})

	_, refused := errors.AsType[*types.ConditionalCheckFailedException](err)
	if refused {
		// a marker of a higher pass is there already (another fold got further): this call did not give the bucket one
		run.add(func(rep *RollUpReport) { rep.BucketsDone++ })

		return nil
	}

	if err != nil {
		return wrapped(dynamoitems.Reduced(err))
	}

	run.add(func(rep *RollUpReport) {
		rep.BucketsFolded++
		rep.ItemsWritten++

		if pass >= dynamoschema.PassFinal {
			rep.BucketsFinal++
		}
	})

	return nil
}

// put writes the items in chunks of [putChunk]; the ones that the service leaves unprocessed are sent again, at most
// [dynamoitems.MaxBatchRounds] times in all.
func (r *Roller) put(ctx context.Context, run *counters, items []item) error {
	for start := 0; start < len(items); start += putChunk {
		err := r.putChunk(ctx, run, items[start:min(start+putChunk, len(items))])
		if err != nil {
			return err
		}
	}

	return nil
}

func (r *Roller) putChunk(ctx context.Context, run *counters, items []item) error {
	pending := make([]types.WriteRequest, len(items))
	for i, held := range items {
		pending[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: held}}
	}

	for round := range dynamoitems.MaxBatchRounds {
		if round > 0 {
			if ctxwait.Sleep(ctx, time.Duration(round)*dynamoitems.BatchPause) != nil {
				// the context error, as before: [context.Cause] of a custom cause would hide context.Canceled
				return wrapped(ctx.Err())
			}
		}

		out, err := r.client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{r.items.Table: pending},
		})

		run.add(func(rep *RollUpReport) { rep.Writes++ })

		if err != nil {
			return wrapped(dynamoitems.Reduced(err))
		}

		if out == nil {
			return store.ErrUnexpectedReply
		}

		left := out.UnprocessedItems[r.items.Table]
		written := len(pending) - len(left)

		run.add(func(rep *RollUpReport) { rep.ItemsWritten += written })

		pending = left
		if len(pending) == 0 {
			return nil
		}
	}

	return dynamoitems.ErrUnprocessed
}

func wrap(op string, err error) error {
	return fmt.Errorf("usage dynamodbrollup adapter: %s: %w", op, err)
}

// wrapped is the error of a call to the shared helpers, or nil: it keeps its class ([errors.Is] still sees it).
func wrapped(err error) error {
	if err == nil {
		return nil
	}

	return err
}
