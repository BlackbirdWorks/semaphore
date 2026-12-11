package dynamodbstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// putChunk is the most puts of one BatchWriteItem (the limit of DynamoDB).
const putChunk = 25

var (
	// ErrNoFlagSets is returned by [Roller.RollUp] when the options name no flag set: this version does not discover
	// them (the caller names them).
	ErrNoFlagSets = errors.New("usage: roll-up needs the flag sets to fold")
	// ErrNilRollUpClient is returned by [NewRoller] when the client is nil.
	ErrNilRollUpClient = errors.New("usage: nil dynamodb client for the roll-up")
)

// RollUpClient is what the roll-up needs of the DynamoDB client: the reads of [Client] and BatchWriteItem.
// [*dynamodb.Client] is one.
type RollUpClient interface {
	Client
	BatchWriteItem(
		ctx context.Context, params *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.BatchWriteItemOutput, error)
}

var _ RollUpClient = (*dynamodb.Client)(nil)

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
	// ItemsWritten is the number of items written (aggregates, fold states and markers).
	ItemsWritten int
	// Reads is the number of Query and BatchGetItem calls, Writes the number of BatchWriteItem calls.
	Reads, Writes int
}

// Roller folds the closed buckets of the table of the exporter into aggregates, so that [Store.Counts] reads a flag of
// a closed bucket from one small item. It is safe for concurrent use when the client is, and several rollers (in
// several regions, at once) may fold the same bucket: a fold is a pure function of the packed items it finds, writes
// absolute values, and never changes or deletes a packed item.
type Roller struct {
	client RollUpClient
	store  *Store
}

// NewRoller returns the roller on the client for the table of the exporter (empty takes [DefaultTable]). The options
// are those of [New].
func NewRoller(client RollUpClient, table string, opts ...Option) (*Roller, error) {
	if client == nil {
		return nil, ErrNilRollUpClient
	}

	reader, err := New(client, table, opts...)
	if err != nil {
		return nil, err
	}

	return &Roller{client: client, store: reader}, nil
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

// RollUp folds the buckets of the options that are old enough: one whose first pass is due ([dynamoschema.FirstPassAt])
// and that is not final yet. The first passes run from that time and the final one from [dynamoschema.FinalPassAt]; in
// between, a count that a writer wrote late is not in the aggregate until the next pass (a pass repeats only the
// shards whose packed items changed). A bucket that failed leaves no marker and the next call redoes what is missing.
func (r *Roller) RollUp(ctx context.Context, opts *RollUpOptions) (RollUpReport, error) {
	ctx, cancel := r.store.bound(ctx)
	defer cancel()

	if len(opts.FlagSets) == 0 {
		return RollUpReport{}, wrap("roll-up", ErrNoFlagSets)
	}

	now := r.store.instant()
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

	for _, name := range opts.FlagSets {
		if !dynamoschema.HoldableSet(name) {
			continue
		}

		for _, res := range kinds {
			err := r.kind(ctx, run, name, res, opts.From, until, now)
			if err != nil {
				return run.report, wrap("roll-up", err)
			}
		}
	}

	return run.report, nil
}

// Marker is what the passes of the roll-up left on a bucket: Found says that some pass folded it, Pass counts the
// passes that wrote the marker, and Final that the final pass did (nothing folds the bucket after it).
type Marker struct {
	Pass  int64
	Found bool
	Final bool
}

// Marker reads the marker of the bucket of the kind that starts at start, in one request. It is how a caller learns
// that a bucket needs no pass before it spends the reads of one.
func (r *Roller) Marker(
	ctx context.Context, flagSet string, res store.Granularity, start time.Time,
) (Marker, error) {
	ctx, cancel := r.store.bound(ctx)
	defer cancel()

	if res != store.Hour && res != store.Day {
		return Marker{}, wrap("marker", store.ErrInvalidGranularity)
	}

	if !dynamoschema.HoldableSet(flagSet) {
		return Marker{}, wrap("marker", store.ErrInvalidPeriod)
	}

	got, err := r.readMarker(ctx, &counters{}, folding{
		set: flagSet, res: res, start: start.UTC(), now: r.store.instant(),
	})
	if err != nil {
		return Marker{}, wrap("marker", err)
	}

	return Marker{Found: got.found, Pass: got.pass, Final: got.final}, nil
}

// kind folds the buckets of one kind of the window.
func (r *Roller) kind(
	ctx context.Context, run *counters, set string, res store.Granularity, from, until time.Time, now int64,
) error {
	if res != store.Hour && res != store.Day {
		return store.ErrInvalidGranularity
	}

	first, last := res.Align(from, until)

	for start := first; start.Before(last); start = start.Add(res.Step()) {
		err := r.bucket(ctx, run, folding{set: set, res: res, start: start, now: now})
		if err != nil {
			return err
		}
	}

	return nil
}

// folding names one bucket of one pass.
type folding struct {
	start time.Time
	set   string
	res   store.Granularity
	now   int64
}

func (f folding) end() time.Time { return f.start.Add(f.res.Step()) }

func (f folding) aggregate() string { return aggregateOf(f.res, f.set, f.start) }

// marker is the marker of a bucket as the last pass left it.
type marker struct {
	pass  int64
	final bool
	found bool
}

// bucket folds one bucket: the marker is written only when every shard is.
func (r *Roller) bucket(ctx context.Context, run *counters, fold folding) error {
	moment := time.Unix(fold.now, 0)
	if moment.Before(dynamoschema.FirstPassAt(fold.end())) {
		run.add(func(rep *RollUpReport) { rep.BucketsWaiting++ })

		return nil
	}

	last, err := r.readMarker(ctx, run, fold)
	if err != nil {
		return err
	}

	final := !moment.Before(dynamoschema.FinalPassAt(fold.end()))
	if last.final {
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

	var (
		wrote   bool
		newest  int64
		newestM sync.Mutex
	)

	tasks := make([]func(context.Context) error, 0, dynamoschema.Shards)

	for _, shard := range dynamoschema.ShardNames() {
		tasks = append(tasks, func(ctx context.Context) error {
			result, errShard := r.shard(ctx, run, fold, shard, stored, legacy[shard])
			if errShard != nil {
				return errShard
			}

			newestM.Lock()
			defer newestM.Unlock()

			wrote = wrote || result.wrote
			newest = max(newest, result.expire)

			return nil
		})
	}

	err = runAll(ctx, tasks)
	if err != nil {
		return err
	}

	if !wrote && last.found && !final {
		return nil
	}

	return r.writeMarker(ctx, run, fold, last, final, newest)
}

// readMarker reads the marker of the bucket.
func (r *Roller) readMarker(ctx context.Context, run *counters, fold folding) (marker, error) {
	var out marker

	partition := fold.aggregate()
	tasks := r.store.batchGet([]item{keyOf(partition, dynamoschema.MarkerSK)}, func(held item) {
		if !live(held, fold.now) {
			return
		}

		out.found = true
		out.pass, _ = number(held, dynamoschema.AttrPass)

		flag, ok := held[dynamoschema.AttrFinal].(*types.AttributeValueMemberBOOL)
		out.final = ok && flag != nil && flag.Value
	})

	run.add(func(rep *RollUpReport) { rep.Reads += len(tasks) })

	return out, runAll(ctx, tasks)
}

// readStored reads what each flag of the bucket has stored: one Query of the aggregate partition. Every pass compares
// its sums with it, so a pass is self-correcting whatever region or pass wrote the aggregates.
func (r *Roller) readStored(ctx context.Context, run *counters, fold folding) (map[string]int64, error) {
	stored := map[string]int64{}

	run.add(func(rep *RollUpReport) { rep.Reads++ })

	err := r.store.queryAll(ctx, r.store.partitionQuery(fold.aggregate(), fold.now), func(held item) bool {
		sortKey, _ := text(held, dynamoschema.AttrSK)
		count, ok := number(held, dynamoschema.AttrN)
		flag, isFlag := dynamoschema.FlagOfAggSK(sortKey)

		if ok && isFlag {
			stored[flag] = count
		}

		return true
	})

	return stored, err
}

// legacyShard is the shared items of earlier versions of one shard: the total of each flag and the latest expiry.
type legacyShard struct {
	counts map[string]int64
	expire int64
}

// readLegacy reads the shared partition of earlier versions once and sorts it into the shards.
func (r *Roller) readLegacy(ctx context.Context, run *counters, fold folding) (map[string]*legacyShard, error) {
	out := map[string]*legacyShard{}
	partition := legacyOf(fold.res, fold.set, fold.start)

	run.add(func(rep *RollUpReport) { rep.Reads++ })

	err := r.store.queryAll(ctx, r.store.partitionQuery(partition, fold.now), func(held item) bool {
		got, ok := readBucket(held, partition, fold.now)
		if !ok {
			return true
		}

		shard := dynamoschema.Shard(got.flag)

		into := out[shard]
		if into == nil {
			into = &legacyShard{counts: map[string]int64{}}
			out[shard] = into
		}

		into.counts[got.flag] += got.n

		expires, _ := number(held, dynamoschema.AttrExp)
		into.expire = max(into.expire, expires)

		return true
	})

	return out, err
}

// shardResult is what one shard of one pass did.
type shardResult struct {
	expire int64
	wrote  bool
}

// shard folds one shard: the packed items are read and summed (with the shared items of earlier versions), and the
// aggregates of the flags whose stored count differs are written. Nothing is deleted: a flag whose packed items have
// expired keeps its aggregate.
func (r *Roller) shard(
	ctx context.Context, run *counters, fold folding, shard string, stored map[string]int64, legacy *legacyShard,
) (shardResult, error) {
	partition := partitionOf(fold.res, fold.set, fold.start, shard)
	sums := map[string]int64{}
	expire := int64(0)

	run.add(func(rep *RollUpReport) { rep.Reads++ })

	err := r.store.queryAll(ctx, r.store.partitionQuery(partition, fold.now), func(held item) bool {
		for flag, count := range readPacked(held, partition, fold.now) {
			sums[flag] += count
		}

		if _, ok := held[dynamoschema.AttrCounts]; ok {
			expires, _ := number(held, dynamoschema.AttrExp)
			expire = max(expire, expires)
		}

		return true
	})
	if err != nil {
		return shardResult{}, err
	}

	if legacy != nil {
		for flag, count := range legacy.counts {
			sums[flag] += count
		}

		expire = max(expire, legacy.expire)
	}

	puts := aggregatePuts(fold, sums, expire, stored)
	if len(puts) == 0 {
		run.add(func(rep *RollUpReport) { rep.ShardsSkipped++ })

		return shardResult{expire: expire}, nil
	}

	err = r.put(ctx, run, puts)
	if err != nil {
		return shardResult{}, err
	}

	run.add(func(rep *RollUpReport) { rep.ShardsFolded++ })

	return shardResult{expire: expire, wrote: true}, nil
}

// aggregatePuts are the aggregate items of the flags of a shard whose stored count differs from the sum.
func aggregatePuts(fold folding, sums map[string]int64, expire int64, stored map[string]int64) []item {
	puts := make([]item, 0, len(sums))
	partition := fold.aggregate()

	for flag, sum := range sums {
		if had, ok := stored[flag]; ok && had == sum {
			continue
		}

		puts = append(puts, item{
			dynamoschema.AttrPK: strAttr(partition), dynamoschema.AttrSK: strAttr(dynamoschema.AggSK(flag)),
			dynamoschema.AttrN: numAttr(sum), dynamoschema.AttrExp: numAttr(expire),
		})
	}

	return puts
}

// writeMarker writes the marker, last: its presence says that every shard of the bucket was folded.
func (r *Roller) writeMarker(
	ctx context.Context, run *counters, fold folding, last marker, final bool, expire int64,
) error {
	run.add(func(rep *RollUpReport) {
		rep.BucketsFolded++

		if final {
			rep.BucketsFinal++
		}
	})

	return r.put(ctx, run, []item{{
		dynamoschema.AttrPK: strAttr(fold.aggregate()), dynamoschema.AttrSK: strAttr(dynamoschema.MarkerSK),
		dynamoschema.AttrAt: numAttr(fold.now), dynamoschema.AttrPass: numAttr(last.pass + 1),
		dynamoschema.AttrFinal: &types.AttributeValueMemberBOOL{Value: final},
		dynamoschema.AttrExp:   numAttr(max(expire, fold.now)),
	}})
}

// put writes the items in chunks of [putChunk]; the ones that the service leaves unprocessed are sent again, at most
// [maxBatchRounds] times in all.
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

	for round := range maxBatchRounds {
		if round > 0 {
			err := pause(ctx, time.Duration(round)*batchPause)
			if err != nil {
				return err
			}
		}

		out, err := r.client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{r.store.table: pending},
		})
		if err != nil {
			return reduced(err)
		}

		if out == nil {
			return fmt.Errorf("%w", store.ErrUnexpectedReply)
		}

		left := out.UnprocessedItems[r.store.table]
		written := len(pending) - len(left)

		run.add(func(rep *RollUpReport) {
			rep.Writes++
			rep.ItemsWritten += written
		})

		pending = left
		if len(pending) == 0 {
			return nil
		}
	}

	return fmt.Errorf("%w", errUnprocessed)
}
