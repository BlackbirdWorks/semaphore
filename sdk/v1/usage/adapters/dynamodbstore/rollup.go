package dynamodbstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// retainFloor is the time that a marker and its aggregates outlive the rounds that look at the bucket.
const retainFloor = 24 * time.Hour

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
	// Force folds each bucket of the window as the pass that is due says, whatever its marker says (even one that is
	// confirmed): the remedy for a replication outage longer than [dynamoschema.ConfirmDelay].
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
			err := r.kind(ctx, run, name, res, opts, until, now)
			if err != nil {
				return run.report, wrap("roll-up", err)
			}
		}
	}

	return run.report, nil
}

// Marker is what the passes of the roll-up left on a bucket: Found says that some pass folded it, Pass is the number
// of the last pass that did ([dynamoschema.PassFirst] to [dynamoschema.PassConfirm]), Final that the final pass ran
// and Confirmed that the confirm pass did (nothing folds the bucket after it). Items is the number of flag items that
// the aggregate partition held after that pass: a reader that finds fewer has not received them all yet. At is when the
// marker was written (for operators: no read depends on it).
type Marker struct {
	At        time.Time
	Pass      int64
	Items     int64
	Found     bool
	Final     bool
	Confirmed bool
}

// BucketRef names one bucket: its flag set, its kind and its start.
type BucketRef struct {
	Start   time.Time
	FlagSet string
	Kind    store.Granularity
}

// Markers reads the markers of the buckets, strongly consistently, in batches of up to 100 keys (BatchGetItem); the
// answer is in the order of the buckets. Each request keeps the timeout of the connection: there is no bound on the
// whole call.
func (r *Roller) Markers(ctx context.Context, refs []BucketRef) ([]Marker, error) {
	return r.readMarkers(ctx, refs, true)
}

// PeekMarkers is [Roller.Markers] with eventually consistent reads (half the read units). It is how a caller learns
// which buckets may need a pass before it spends the reads of one: a marker that has not reached the replica yet only
// delays the answer by a round, or costs one claim that finds the bucket folded (the fold reads the marker strongly).
func (r *Roller) PeekMarkers(ctx context.Context, refs []BucketRef) ([]Marker, error) {
	return r.readMarkers(ctx, refs, false)
}

func (r *Roller) readMarkers(ctx context.Context, refs []BucketRef, consistent bool) ([]Marker, error) {
	out := make([]Marker, len(refs))
	keys := make([]item, 0, len(refs))
	byPartition := make(map[string]int, len(refs))

	for i, ref := range refs {
		if ref.Kind != store.Hour && ref.Kind != store.Day {
			return nil, wrap("marker", store.ErrInvalidGranularity)
		}

		if !dynamoschema.HoldableSet(ref.FlagSet) {
			return nil, wrap("marker", store.ErrInvalidPeriod)
		}

		partition := aggregateOf(ref.Kind, ref.FlagSet, ref.Start.UTC())
		byPartition[partition] = i

		keys = append(keys, keyOf(partition, dynamoschema.MarkerSK))
	}

	now := r.store.instant()
	tasks := r.store.batchGetRead(keys, consistent, func(held item) {
		partition, _ := text(held, dynamoschema.AttrPK)

		pos, ok := byPartition[partition]
		if ok && live(held, now) {
			out[pos] = markerOf(held)
		}
	})

	err := runAll(ctx, tasks)
	if err != nil {
		return nil, wrap("marker", err)
	}

	return out, nil
}

// markerOf reads the marker attributes of an item.
func markerOf(held item) Marker {
	at, _ := number(held, dynamoschema.AttrAt)
	pass, _ := number(held, dynamoschema.AttrPass)
	items, _ := number(held, dynamoschema.AttrItems)

	return Marker{
		Found: true, Pass: pass, Items: items, At: time.Unix(at, 0).UTC(),
		Final:     boolean(held, dynamoschema.AttrFinal),
		Confirmed: boolean(held, dynamoschema.AttrConfirmed),
	}
}

func boolean(held item, name string) bool {
	flag, ok := held[name].(*types.AttributeValueMemberBOOL)

	return ok && flag != nil && flag.Value
}

// kind folds the buckets of one kind of the window.
func (r *Roller) kind(
	ctx context.Context,
	run *counters,
	set string,
	res store.Granularity,
	opts *RollUpOptions,
	until time.Time,
	now int64,
) error {
	if res != store.Hour && res != store.Day {
		return store.ErrInvalidGranularity
	}

	first, last := res.Align(opts.From, until)

	for start := first; start.Before(last); start = start.Add(res.Step()) {
		err := r.bucket(ctx, run, folding{set: set, res: res, start: start, now: now, force: opts.Force})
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

func (f folding) aggregate() string { return aggregateOf(f.res, f.set, f.start) }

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

	var (
		newest  = fold.retainUntil()
		flags   = map[string]struct{}{}
		newestM sync.Mutex
	)

	for flag := range stored {
		flags[flag] = struct{}{}
	}

	tasks := make([]func(context.Context) error, 0, dynamoschema.Shards)

	for _, shard := range dynamoschema.ShardNames() {
		tasks = append(tasks, func(ctx context.Context) error {
			result, errShard := r.shard(ctx, run, fold, shard, stored, legacy[shard])
			if errShard != nil {
				return errShard
			}

			newestM.Lock()
			defer newestM.Unlock()

			newest = max(newest, result.expire)

			for _, flag := range result.flags {
				flags[flag] = struct{}{}
			}

			return nil
		})
	}

	err = runAll(ctx, tasks)
	if err != nil {
		return err
	}

	return r.writeMarker(ctx, run, fold, pass, newest, len(flags))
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
	flags  []string
	expire int64
}

// shard folds one shard: the packed items are read and summed (with the shared items of earlier versions), and the
// aggregates of the flags whose stored count differs are written. Nothing is deleted: a flag whose packed items have
// expired keeps its aggregate.
func (r *Roller) shard(
	ctx context.Context, run *counters, fold folding, shard string, stored map[string]int64, legacy *legacyShard,
) (shardResult, error) {
	partition := partitionOf(fold.res, fold.set, fold.start, shard)
	sums := map[string]int64{}
	expire := fold.retainUntil()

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

	flags := slices.Collect(maps.Keys(sums))

	puts := aggregatePuts(fold, sums, expire, stored)
	if len(puts) == 0 {
		run.add(func(rep *RollUpReport) { rep.ShardsSkipped++ })

		return shardResult{expire: expire, flags: flags}, nil
	}

	err = r.put(ctx, run, puts)
	if err != nil {
		return shardResult{}, err
	}

	run.add(func(rep *RollUpReport) { rep.ShardsFolded++ })

	return shardResult{expire: expire, flags: flags}, nil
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

// writeMarker writes the marker, last: its presence says that every shard of the bucket was folded by the pass. It is
// written by every pass, so that the relays that look at the bucket after it see which passes ran. Its time is the time
// of the write, and items is the number of flag items that the aggregate partition holds now.
func (r *Roller) writeMarker(
	ctx context.Context, run *counters, fold folding, pass int, expire int64, items int,
) error {
	run.add(func(rep *RollUpReport) {
		rep.BucketsFolded++

		if pass >= dynamoschema.PassFinal {
			rep.BucketsFinal++
		}
	})

	return r.put(ctx, run, []item{{
		dynamoschema.AttrPK: strAttr(fold.aggregate()), dynamoschema.AttrSK: strAttr(dynamoschema.MarkerSK),
		dynamoschema.AttrAt: numAttr(r.store.instant()), dynamoschema.AttrPass: numAttr(int64(pass)),
		dynamoschema.AttrItems:     numAttr(int64(items)),
		dynamoschema.AttrFinal:     &types.AttributeValueMemberBOOL{Value: pass >= dynamoschema.PassFinal},
		dynamoschema.AttrConfirmed: &types.AttributeValueMemberBOOL{Value: pass >= dynamoschema.PassConfirm},
		dynamoschema.AttrExp:       numAttr(max(expire, fold.retainUntil())),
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
