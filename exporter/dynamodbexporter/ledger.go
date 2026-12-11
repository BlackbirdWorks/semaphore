package dynamodbexporter

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
)

const (
	// lateness is how long after its end a bucket keeps the running totals of this writer. A record of a bucket that
	// is older than that, and that has no running total any more, goes the late way (see [ledger.absorb]).
	lateness = time.Hour
	// maxDirtyAge is how long a total that could not be written is kept after its bucket closed: older than that it
	// is dropped (and counted in [Stats.Aged]), so that a store that stays down does not grow the memory for ever.
	maxDirtyAge = 24 * time.Hour
	// lastUseInterval is how often one relay writes the last use of one flag: the first use it sees in the process, and
	// then at most once in this time.
	lastUseInterval = 10 * time.Minute
	// writerBytes is the number of random bytes of the identity of a writer: 96 bits, so that the writers of one
	// bucket (hundreds) never meet.
	writerBytes = 12
	// hoursPerDay is the length of a daily bucket.
	hoursPerDay = 24
	// maxItemBytes is the size budget of one counter item: DynamoDB refuses an item over 400 KB, and the totals of a
	// shard that would pass this go to a further item (part) of the same writer. The room up to the limit is for the
	// growth of the totals themselves (a total grows by a few digits) and for the estimate of the sizes.
	maxItemBytes = 300 * 1024
	// writerBytesLen is the length of the writer part of a sort key (see [writerKey]), maxParts the most parts the
	// estimate counts digits for, numberSize the size of a number attribute at most, mapOverhead the overhead of the map
	// and entryOverhead the one of an entry of it.
	writerBytesLen = 32
	maxParts       = 99999
	numberSize     = 21
	mapOverhead    = 3
	entryOverhead  = 3
)

// itemKey is one counter item of this writer: one shard of one bucket of one flag set. The flags of a shard share the
// item (more than one item when they do not fit the size budget, see [packed]).
type itemKey struct {
	set   string
	shard string
	start int64
	// generation is 0 for the normal writer key and the number of the late write for the late way.
	generation uint32
	day        bool
}

// counter is one item (a part) of this writer in a shard: the running total of each flag it holds. Clean means the
// store holds it, or a newer version of it.
type counter struct {
	counts map[string]int64
	// size is the encoded size of the item in bytes, kept up to date as totals are added.
	size int
	// version is the version of the last write attempt of this item; it grows by one for every attempt whose content
	// differs from the one before, so a repeat of an attempt (same content) keeps it.
	version int64
	dirty   bool
	// changed is set when the content changed since the version was taken.
	changed bool
	// sealed is set when the seal of this part was written.
	sealed bool
}

// packed is what one writer holds of one shard of one bucket: the parts, and the part each flag is in. A flag keeps its
// part for the life of the bucket in the process, so no flag is in two parts.
type packed struct {
	expire time.Time
	// since is when the item was made in memory: with the end of its bucket it dates the age cap.
	since  time.Time
	placed map[string]int
	parts  []*counter
	// base is the size of an item with no flag: its keys, the names and the fixed attributes.
	base int
}

// lastKey names the last use of one flag.
type lastKey struct {
	set  string
	flag string
}

// lastUse is the newest use of a flag that this relay has seen. written is the time of the last successful write.
type lastUse struct {
	expire  time.Time
	written time.Time
	at      int64
	// everWritten is false until the first write of this entry succeeded.
	everWritten bool
	dirty       bool
}

// write is one counter write of a flush: the whole map of one part of one item. A seal is the last write of a closed
// bucket.
type write struct {
	counts map[string]int64
	key    itemKey
	// expire is the expiry of the item in Unix seconds.
	expire  int64
	version int64
	part    int
	seal    bool
}

// lastWrite is one last-use write of a flush.
type lastWrite struct {
	expire time.Time
	key    lastKey
	at     int64
}

// Stats is what the exporter knows about its own writes. The counts are since the start of the process.
type Stats struct {
	// Tracked is the number of running totals held in memory (clean and dirty).
	Tracked int
	// Dirty is the number of totals that are not written yet: absorbed from records the manager already considers
	// delivered, and written again at every flush until the store takes them.
	Dirty int
	// Written is the number of writes (counters and last uses) that the store took. A write that the condition refused
	// counts: a newer value, or a larger total of this writer, was stored already.
	Written int
	// Failed is the number of writes that failed for a reason that may pass (each is tried again by the next flush).
	Failed int
	// Aged is the number of totals dropped because they stayed unwritten for longer than the age cap.
	Aged int
	// Refused is the number of items that DynamoDB refused for good and that were dropped.
	Refused int
	// Lost is the number of totals that the last Close could not write.
	Lost int
}

// ledger is what one exporter knows of what it counted: the running totals of the flags in each bucket that is not past
// its end plus [lateness], packed in one item for each shard, whether the store holds them, and the last uses not
// written yet. The exporter owns the counts: a record is absorbed once, whatever happens to the writes. Its methods are
// called under the lock of the exporter's flush.
type ledger struct {
	items  map[itemKey]*packed
	last   map[lastKey]*lastUse
	writer string
	stats  Stats
	// generation is the number of the last late write: a late record gets a fresh one, so its item is new.
	generation uint32
}

// identity is the random part of the writer keys, made on first use.
func (l *ledger) identity() (string, error) {
	if l.writer != "" {
		return l.writer, nil
	}

	raw := make([]byte, writerBytes)

	_, err := rand.Read(raw)
	if err != nil {
		return "", fmt.Errorf("dynamodbexporter: no writer identity: %w", err)
	}

	l.writer = hex.EncodeToString(raw)

	return l.writer, nil
}

// writerKey is the writer part of the sort key: the identity of the process and the generation.
func writerKey(identity string, generation uint32) string {
	return fmt.Sprintf("%s%08x", identity, generation)
}

func (l *ledger) snapshot() Stats {
	out := l.stats

	for _, held := range l.items {
		out.Tracked += len(held.parts)
	}

	out.Dirty = l.remaining()

	return out
}

func bucketEnd(key itemKey) time.Time {
	span := time.Hour
	if key.day {
		span = hoursPerDay * time.Hour
	}

	return time.Unix(key.start, 0).Add(span)
}

func closed(key itemKey, now time.Time) bool { return !now.Before(bucketEnd(key).Add(lateness)) }

// partitionOf is the partition key of an item.
func partitionOf(key itemKey) string {
	start := time.Unix(key.start, 0)
	if key.day {
		return dynamoschema.DayPK(key.set, start, key.shard)
	}

	return dynamoschema.HourPK(key.set, start, key.shard)
}

// baseSize is the size of an item of this key with no flag: the sizes of the key and of the names and numbers that are
// always there.
func baseSize(key itemKey) int {
	sortKey := writerBytesLen + len("#") + len(strconv.Itoa(maxParts))

	return len(partitionOf(key)) + sortKey + len(dynamoschema.AttrPK) + len(dynamoschema.AttrSK) +
		len(dynamoschema.AttrCounts) + len(dynamoschema.AttrVersion) + len(dynamoschema.AttrExp) +
		3*numberSize + mapOverhead
}

// entrySize is the size of one flag in the map: its key, the digits of its total and the overhead of an entry.
func entrySize(flag string, count int64) int {
	return len(flag) + len(strconv.FormatInt(count, 10)) + entryOverhead
}

// add counts delta into the total of the flag, in the part the flag is in; a flag that is new goes to the first part
// with room for it, and to a new part when there is none.
func (p *packed) add(flag string, delta int64) {
	index, placed := p.placed[flag]
	if !placed {
		index = p.room(entrySize(flag, delta))
		p.placed[flag] = index
	}

	part := p.parts[index]
	before, held := part.counts[flag]
	after := before + delta

	if held {
		part.size += len(strconv.FormatInt(after, 10)) - len(strconv.FormatInt(before, 10))
	} else {
		part.size += entrySize(flag, after)
	}

	part.counts[flag] = after
	part.dirty = true
	part.changed = true
	part.sealed = false
}

// room is the index of the first part that has room for an entry of the size, and a new part when none has.
func (p *packed) room(entry int) int {
	for i, part := range p.parts {
		if part.size+entry <= maxItemBytes {
			return i
		}
	}

	p.parts = append(p.parts, &counter{counts: map[string]int64{}, size: p.base})

	return len(p.parts) - 1
}

// dirty is the number of parts not written.
func (p *packed) dirty() int {
	count := 0

	for _, part := range p.parts {
		if part.dirty {
			count++
		}
	}

	return count
}

// absorb counts every record of the batch into the running totals and marks the items dirty. A bucket that is closed
// and has no item in memory takes the late way: a fresh item under the next generation, which no write of this writer
// has used. It returns the number of flags that DynamoDB cannot hold (left out).
func (l *ledger) absorb(now time.Time, batch usagefold.Batch) (int, error) {
	_, err := l.identity()
	if err != nil {
		return 0, err
	}

	if l.items == nil {
		l.items = map[itemKey]*packed{}
		l.last = map[lastKey]*lastUse{}
	}

	skipped := 0
	late := l.generation + 1
	usedLate := false

	for _, name := range batch.SetNames() {
		set := batch.Sets[name]

		if !dynamoschema.HoldableSet(name) {
			skipped += len(set.FlagKeys())

			continue
		}

		for _, flag := range set.FlagKeys() {
			if !l.absorbLast(name, flag, set) {
				skipped++
			}
		}

		usedLate = l.absorbBuckets(now, name, set.Hours, false, late) || usedLate
		usedLate = l.absorbBuckets(now, name, set.Days, true, late) || usedLate
	}

	if usedLate {
		l.generation = late
	}

	return skipped, nil
}

func (l *ledger) absorbLast(set, flag string, fold *usagefold.Set) bool {
	used := fold.Last[flag]

	_, ok := dynamoschema.LastGSK(used, flag)
	if !ok || !dynamoschema.HoldableFlag(flag) {
		return false
	}

	key := lastKey{set: set, flag: flag}

	held := l.last[key]
	if held == nil {
		held = &lastUse{}
		l.last[key] = held
	}

	if !held.dirty || used >= held.at {
		held.at = used
		held.expire = fold.LastExpireAt
	}

	held.dirty = true

	return true
}

func (l *ledger) absorbBuckets(
	now time.Time, set string, buckets []usagefold.Bucket, day bool, late uint32,
) bool {
	usedLate := false

	for _, bucket := range buckets {
		for _, flag := range bucket.FlagKeys() {
			if !dynamoschema.HoldableFlag(flag) {
				continue
			}

			key := itemKey{set: set, shard: dynamoschema.Shard(flag), start: bucket.Start.Unix(), day: day}

			held := l.items[key]
			if held == nil && closed(key, now) {
				key.generation = late
				usedLate = true
				held = l.items[key]
			}

			if held == nil {
				held = &packed{since: now, placed: map[string]int{}, base: baseSize(key)}
				l.items[key] = held
			}

			held.expire = bucket.ExpireAt
			held.add(flag, bucket.Counts[flag])
		}
	}

	return usedLate
}

// plan lists what a flush writes: every dirty part, the seal of every closed clean part, and the last uses that are
// due. It first drops the items that are past the age cap. With final set (the close of the exporter) every dirty last
// use is due, and no seal is made.
func (l *ledger) plan(now time.Time, final bool) ([]*write, []lastWrite) {
	l.age(now)

	return l.planCounters(now, final), l.planLasts(now, final)
}

func (l *ledger) planCounters(now time.Time, final bool) []*write {
	var writes []*write

	for key, held := range l.items {
		for index, part := range held.parts {
			switch {
			case part.dirty:
				if part.changed {
					part.version++
					part.changed = false
				}

				writes = append(writes, &write{
					key: key, part: index, counts: part.counts, version: part.version, expire: held.expire.Unix(),
				})
			case !final && key.generation == 0 && closed(key, now) && !part.sealed:
				writes = append(writes, &write{
					key:     key,
					part:    index,
					counts:  part.counts,
					version: part.version,
					expire:  held.expire.Unix(),
					seal:    true,
				})
			}
		}
	}

	slices.SortFunc(writes, compareWrites)

	return writes
}

func (l *ledger) planLasts(now time.Time, final bool) []lastWrite {
	var lasts []lastWrite

	for key, held := range l.last {
		if held.dirty && (final || !held.everWritten || now.Sub(held.written) >= lastUseInterval) {
			lasts = append(lasts, lastWrite{key: key, at: held.at, expire: held.expire})
		}

		if !held.dirty && now.Sub(held.written) >= lastUseInterval {
			delete(l.last, key)
		}
	}

	slices.SortFunc(lasts, func(a, b lastWrite) int {
		return cmp.Or(cmp.Compare(a.key.set, b.key.set), cmp.Compare(a.key.flag, b.key.flag))
	})

	return lasts
}

// due reports whether a flush has something to write: a dirty part, the seal of a closed part, or a last use that is
// due. The background retry uses it to start no pass (and no span) when there is nothing to do.
func (l *ledger) due(now time.Time) bool {
	for key, held := range l.items {
		for _, part := range held.parts {
			if part.dirty || (key.generation == 0 && closed(key, now) && !part.sealed) {
				return true
			}
		}
	}

	for _, held := range l.last {
		if held.dirty && (!held.everWritten || now.Sub(held.written) >= lastUseInterval) {
			return true
		}
	}

	return false
}

func compareWrites(a, b *write) int {
	return cmp.Or(
		cmp.Compare(a.key.set, b.key.set), compareBool(a.key.day, b.key.day), cmp.Compare(a.key.start, b.key.start),
		cmp.Compare(a.key.shard, b.key.shard), cmp.Compare(a.key.generation, b.key.generation),
		cmp.Compare(a.part, b.part),
	)
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case b:
		return -1
	}

	return 1
}

// age drops the items that have dirty parts whose bucket closed, and which were held, for longer than [maxDirtyAge].
func (l *ledger) age(now time.Time) {
	for key, held := range l.items {
		dirty := held.dirty()
		if dirty == 0 {
			continue
		}

		from := bucketEnd(key)
		if held.since.After(from) {
			from = held.since
		}

		if now.Sub(from) >= maxDirtyAge {
			delete(l.items, key)
			l.stats.Aged += dirty
		}
	}
}

// settleCounter takes the answer to one counter write. ok is true when the store holds the item (or a newer version of
// it); gone is true when the item was refused for good and is dropped.
func (l *ledger) settleCounter(done *write, ok, gone bool) {
	held := l.items[done.key]
	if held == nil || done.part >= len(held.parts) {
		return
	}

	part := held.parts[done.part]

	switch {
	case gone:
		part.counts = map[string]int64{}
		part.size = held.base
		part.dirty = false
		part.changed = false

		l.stats.Refused++
	case !ok:
		part.dirty = true
	case done.seal:
		part.sealed = true

		if held.allSealed() {
			delete(l.items, done.key)
		}
	default:
		// the content that was written is the one the part holds: a record cannot come in under the lock of the flush
		part.dirty = false

		if done.key.generation != 0 && held.dirty() == 0 {
			delete(l.items, done.key)
		}
	}
}

// allSealed reports whether every part was sealed after its last change.
func (p *packed) allSealed() bool {
	for _, part := range p.parts {
		if !part.sealed || part.dirty {
			return false
		}
	}

	return true
}

// settleLast takes the answer to one last-use write.
func (l *ledger) settleLast(done lastWrite, ok bool, now time.Time) {
	held := l.last[done.key]
	if held == nil || !ok {
		return
	}

	held.dirty = false
	held.everWritten = true
	held.written = now
}

// unwritten is the number of parts and last uses that are still dirty.
func (l *ledger) unwritten() int {
	count := 0

	for _, held := range l.last {
		if held.dirty {
			count++
		}
	}

	return count + l.remaining()
}

// remaining is the number of parts that are still dirty.
func (l *ledger) remaining() int {
	count := 0

	for _, held := range l.items {
		count += held.dirty()
	}

	return count
}
