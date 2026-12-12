package dynamoitems

import (
	"maps"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Folded reports whether the bucket that starts at start is old enough for the roll-up to have folded it: the first
// pass is due at [dynamoschema.FirstPassAt]. A younger bucket is read from the packed items, and never from the
// aggregates (a fold of a bucket that a writer may still change would be an undercount).
func Folded(res store.Granularity, start time.Time, now int64) bool {
	return !time.Unix(now, 0).Before(dynamoschema.FirstPassAt(start.Add(res.Step())))
}

// AggregateOf is the partition key of the shard aggregates of a bucket.
func AggregateOf(res store.Granularity, flagSet string, start time.Time) string {
	if res == store.Day {
		return dynamoschema.AggDayPK(flagSet, start)
	}

	return dynamoschema.AggHourPK(flagSet, start)
}

// Part is one item of the aggregate of a shard: the totals it holds, the pass and the time of the write that
// made it, and the number of parts that write had.
type Part struct {
	Counts map[string]int64
	Gen    string
	Pass   int64
	At     int64
	Parts  int64
	Exp    int64
}

// ShardParts are the items of the aggregate of one shard of one bucket that a read found, by part number.
type ShardParts map[int]Part

// Complete is the totals of the shard when what was found is one whole answer: the first part is there and so is every
// part that it counts, all of one write (the same pass and time, the same number of parts). Anything less is not an
// answer (replication delivers items one by one, in any order), and the shard is read from the packed items.
func (p ShardParts) Complete() (map[string]int64, bool) {
	base, ok := p[0]
	if !ok || base.Parts < 1 || base.Parts > int64(len(p)) {
		return nil, false
	}

	out := make(map[string]int64, len(base.Counts))
	maps.Copy(out, base.Counts)

	for part := 1; part < int(base.Parts); part++ {
		other, held := p[part]
		if !held || other.Gen != base.Gen || other.Parts != base.Parts {
			return nil, false
		}

		maps.Copy(out, other.Counts)
	}

	return out, true
}

// ExpiresBefore is true when a part of the shard expires before the instant: a fold that plans a later expiry rewrites
// the shard, so that the aggregate does not expire while the fold says the bucket is kept.
func (p ShardParts) ExpiresBefore(expire int64) bool {
	for _, part := range p {
		if part.Exp < expire {
			return true
		}
	}

	return false
}

// Aggregates collects what the parallel reads find of the aggregates: the parts of each shard of each bucket, for each
// position of the answer.
type Aggregates struct {
	ByPos       map[int]map[string]ShardParts
	Partitions  map[int]string
	PositionsOf map[string]int
	mu          sync.Mutex
}

// NewAggregates returns an empty collector.
func NewAggregates() *Aggregates {
	return &Aggregates{
		ByPos: map[int]map[string]ShardParts{}, Partitions: map[int]string{}, PositionsOf: map[string]int{},
	}
}

// Track says that the bucket at pos is read from the aggregate partition.
func (a *Aggregates) Track(pos int, partition string) {
	a.Partitions[pos] = partition
	a.PositionsOf[partition] = pos
}

// Take records one item of the aggregate partition of the bucket at pos; an item that is no shard aggregate (the
// marker, the claim) or is not live is left out.
func (a *Aggregates) Take(pos int, partition string, held Item, now int64) {
	sortKey, ok := Text(held, dynamoschema.AttrSK)
	shard, part, okShard := dynamoschema.ParseAggShardSK(sortKey)
	counts := ReadPacked(held, partition, now)

	if !ok || !okShard || counts == nil {
		return
	}

	pass, _ := Number(held, dynamoschema.AttrPass)
	wrote, _ := Number(held, dynamoschema.AttrAt)
	parts, _ := Number(held, dynamoschema.AttrParts)
	exp, _ := Number(held, dynamoschema.AttrExp)
	gen, _ := Text(held, dynamoschema.AttrGen)

	a.mu.Lock()
	defer a.mu.Unlock()

	shards := a.ByPos[pos]
	if shards == nil {
		shards = map[string]ShardParts{}
		a.ByPos[pos] = shards
	}

	if shards[shard] == nil {
		shards[shard] = ShardParts{}
	}

	shards[shard][part] = Part{Counts: counts, Pass: pass, At: wrote, Parts: parts, Exp: exp, Gen: gen}
}

// Collect is the function that sorts each item that a read returns into the bucket it belongs to.
func (a *Aggregates) Collect(now int64) func(Item) {
	return func(held Item) {
		partition, _ := Text(held, dynamoschema.AttrPK)
		if pos, ok := a.PositionsOf[partition]; ok {
			a.Take(pos, partition, held, now)
		}
	}
}
