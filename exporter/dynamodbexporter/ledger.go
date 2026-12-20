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
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

const (
	// lateness is how long after its end a bucket keeps the running totals of this writer. A record of a bucket that
	// is older than that, and that has no running total any more, goes the late way (see [ledger.absorb]).
	lateness = dynamoschema.Lateness
	// lateIdle is how long an item of the late way (a record for a bucket that closed and has no running total any more)
	// stays in memory after its last change: a stream of late records of one (bucket, kind, shard) rewrites that one
	// item, with absolute totals and a rising version, in place of making an item for each batch.
	lateIdle = time.Hour
	// maxDirtyAge is how long a total that could not be written is kept after its bucket ended: older than that it
	// is dropped (and counted in [Stats.Aged]), so that a store that stays down does not grow the memory for ever.
	maxDirtyAge = dynamoschema.MaxDirtyAge
	// lastUseInterval is how often one relay writes the last use of one flag: the first use it sees in the process, and
	// then at most once in this time.
	lastUseInterval = 10 * time.Minute
	// writerBytes is the number of random bytes of the identity of a writer: 96 bits, so that the writers of one
	// bucket (hundreds) never meet.
	writerBytes = 12
	// hoursPerDay is the length of a daily bucket.
	hoursPerDay = 24
	// maxItemBytes is the size budget of one counter item ([dynamoschema.MaxItemBytes], shared with the aggregates):
	// the totals of a shard that would pass this go to a further item (part) of the same writer.
	maxItemBytes = dynamoschema.MaxItemBytes
	// writerBytesLen is the length of the writer part of a sort key (see [writerKey]), maxParts the most parts the
	// estimate counts digits for, numberSize the size of a number attribute at most, mapOverhead the overhead of the map
	// and the overhead of an entry of it is [dynamoschema.EntryOverhead].
	writerBytesLen = 32
	maxParts       = 99999
	numberSize     = 21
	mapOverhead    = 3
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
	// dropped is set when the store refused this part for good (see [stateRefused]): it is never written again and
	// never sealed, so what it stored earlier stays stored. Its totals stay in memory, and the flags it held count
	// into a fresh part from then on (see [packed.add]).
	dropped bool
}

// packed is what one writer holds of one shard of one bucket: the parts, and the part each flag is in. A flag keeps its
// part for the life of the bucket in the process, so no flag is in two parts.
type packed struct {
	expire time.Time
	// touched is when a record last came into the item: it dates the idle end of an item of the late way.
	touched time.Time
	placed  map[string]int
	parts   []*counter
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
	// Refused is the number of items (parts) that DynamoDB refused for good (a validation error of the item itself) and
	// that were dropped: never written again and never sealed, what they stored earlier stays stored.
	Refused int
	// TooLate is the number of flag-bucket entries dropped because their bucket ended more than the age cap ago: the
	// roll-up may have folded that bucket for good, so nothing is written for it any more. The unit is one flag in one
	// bucket of one flag set, not one record: several records of a flag in one bucket count once, and a record that
	// falls in an hour and a day bucket that are both too old counts twice.
	TooLate int
	// Lost is the number of totals that the last Close could not write.
	Lost int
	// RollUpRounds is the number of rounds of the roll-up loop that ended (a round that finds nothing to do counts).
	RollUpRounds int
	// RollUpPasses is the number of folds this exporter made of a closed bucket (a first or a final pass).
	RollUpPasses int
	// RollUpSkippedMarker is the number of passes it did not make because the marker of the bucket already covered them
	// (another relay folded it).
	RollUpSkippedMarker int
	// RollUpSkippedClaim is the number of passes it did not make because another relay held the claim of the bucket.
	RollUpSkippedClaim int
	// RollUpMarkerReads is the number of marker keys it asked for (eventually consistent reads): only for buckets whose
	// pass that is due it has not seen covered.
	RollUpMarkerReads int
	// RollUpFailed is the number of passes that failed (marker, claim or fold): each is tried again later.
	RollUpFailed int
}

// ledger is what one exporter knows of what it counted: the running totals of the flags in each bucket that is not past
// its end plus [lateness], packed in one item for each shard, whether the store holds them, and the last uses not
// written yet. The exporter owns the counts: a record is absorbed once, whatever happens to the writes. Its methods are
// called under the lock of the exporter's flush.
type ledger struct {
	items map[itemKey]*packed
	last  map[lastKey]*lastUse
	// lateGen is the generation of the late item of each (bucket, kind, shard) that is held in memory (the key has
	// generation 0); generation is the last number given.
	lateGen map[itemKey]uint32
	// sets is the flag sets this exporter has counted in since it started: the roll-up looks at the closed buckets of
	// these. It is memory only and never shrinks (a relay serves a bounded number of flag sets).
	sets map[string]struct{}
	// covered is, for each closed bucket in the horizon, the highest pass this exporter has seen covered by a marker
	// (read, or written by its own fold); a bucket is not asked about again until a higher pass is due.
	covered map[bucketRef]int64
	// failing are the buckets whose last roll-up attempt failed and that no fold or marker has settled since.
	failing map[bucketRef]struct{}
	// retry is when a failing bucket is tried again, and how many failures in a row it has had.
	retry      map[bucketRef]retryState
	writer     string
	stats      Stats
	generation uint32
}

// bucketRef names a bucket in the memory of the covered passes.
type bucketRef struct {
	set   string
	start int64
	day   bool
}

// retryState is the backoff of one failing bucket of the roll-up.
type retryState struct {
	at     time.Time
	streak int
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
func entrySize(flag string, count int64) int { return dynamoschema.EntrySize(flag, count) }

// add counts delta into the total of the flag, in the part the flag is in; a flag that is new goes to the first part
// with room for it, and to a new part when there is none.
func (p *packed) add(flag string, delta int64) {
	index, placed := p.placed[flag]
	if placed && p.parts[index].dropped {
		// the part that held the flag is refused for good: what it stored stays, and the counts since the drop go to
		// a part of their own, so that the sum the reader makes is the stored total plus these
		placed = false
	}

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
		if !part.dropped && part.size+entry <= maxItemBytes {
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
		if part.dirty && !part.dropped {
			count++
		}
	}

	return count
}

// absorb counts every record of the batch into the running totals and marks the items dirty. A bucket that is closed
// and has no item in memory takes the late way: one item for each (bucket, kind, shard) under a generation that no
// other item of this writer has used, kept in memory (see [lateIdle]) so that more late records rewrite it. It returns
// the number of flags that DynamoDB cannot hold (left out).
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

		l.absorbBuckets(now, name, set.Hours, false)
		l.absorbBuckets(now, name, set.Days, true)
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

	switch {
	case !held.everWritten && !held.dirty, used > held.at:
		// a first use, or a newer one: the time never moves backwards, a late record leaves what was written alone
		held.at = used
		held.expire = fold.LastExpireAt
		held.dirty = true
	case used == held.at && fold.LastExpireAt.After(held.expire):
		held.expire = fold.LastExpireAt
		held.dirty = true
	}

	return true
}

func (l *ledger) absorbBuckets(now time.Time, set string, buckets []usagefold.Bucket, day bool) {
	for _, bucket := range buckets {
		for _, flag := range bucket.FlagKeys() {
			if !dynamoschema.HoldableFlag(flag) {
				continue
			}

			key := itemKey{set: set, shard: dynamoschema.Shard(flag), start: bucket.Start.Unix(), day: day}

			if !now.Before(bucketEnd(key).Add(maxDirtyAge)) {
				// the roll-up may have folded this bucket for good (see [dynamoschema.MaxDirtyAge]): never write it
				l.stats.TooLate++

				continue
			}

			l.know(set)

			held := l.items[key]
			if held == nil && closed(key, now) {
				key.generation = l.lateGeneration(key)
				held = l.items[key]
			}

			if held == nil {
				held = &packed{placed: map[string]int{}, base: baseSize(key)}
				l.items[key] = held
			}

			held.expire = bucket.ExpireAt
			held.touched = now
			held.add(flag, bucket.Counts[flag])
		}
	}
}

// lateGeneration is the generation of the late item of the bucket (the key has generation 0): the one it has, or the
// next number when it has none.
func (l *ledger) lateGeneration(key itemKey) uint32 {
	if l.lateGen == nil {
		l.lateGen = map[itemKey]uint32{}
	}

	if gen, ok := l.lateGen[key]; ok {
		return gen
	}

	l.generation++
	l.lateGen[key] = l.generation

	return l.generation
}

// forget removes an item from memory. The late item of a bucket is forgotten with its generation, so that a later
// record takes a new one (a new sort key, whose version starts again).
func (l *ledger) forget(key itemKey) {
	delete(l.items, key)

	if key.generation != 0 {
		base := key
		base.generation = 0
		delete(l.lateGen, base)
	}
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
			case part.dropped:
			case part.dirty:
				if part.changed {
					part.version++
					part.changed = false
				}

				writes = append(writes, &write{
					key: key, part: index, counts: part.counts, version: part.version, expire: held.expire.Unix(),
				})
			case !final && held.sealDue(key, now) && !part.sealed:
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
			if part.dropped {
				continue
			}

			if part.dirty || (held.sealDue(key, now) && !part.sealed) {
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

// age drops the items that have dirty parts whose bucket closed, and which were held, for longer than [maxDirtyAge]; it
// also forgets the items that need nothing more: a closed item whose parts are all sealed or dropped, and a late item
// that is clean, was not changed for [lateIdle] and is sealed.
func (l *ledger) age(now time.Time) {
	for key, held := range l.items {
		dirty := held.dirty()
		if dirty == 0 {
			if held.done(key, now) {
				l.forget(key)
			}

			continue
		}

		// the age is the one of the bucket, whenever the item was made in memory: nothing is written once the final
		// pass of the roll-up may have run (see [dynamoschema.MaxDirtyAge])
		if now.Sub(bucketEnd(key)) >= maxDirtyAge {
			l.forget(key)
			l.stats.Aged += dirty
		}
	}
}

// sealDue reports whether the clean parts of the item are to be sealed now: a closed bucket, and for a late item (its
// bucket closed long ago) the end of its idle time. The seal is written with a later time than the last write, so it
// wins over a total that a replica with a clock that runs ahead kept.
func (p *packed) sealDue(key itemKey, now time.Time) bool {
	if key.generation != 0 {
		return now.Sub(p.touched) >= lateIdle
	}

	return closed(key, now)
}

// done reports whether a clean item needs nothing more from the ledger: every part is sealed after its last change.
func (p *packed) done(key itemKey, now time.Time) bool {
	return p.sealDue(key, now) && p.allSealed()
}

// settleCounter takes the answer to one counter write. ok is true when the store holds the item (or a newer version of
// it); gone is true when the item was refused for good and is dropped. Records may have come in while the write was
// out: such a part stays dirty (it has a newer content than the one that was written).
func (l *ledger) settleCounter(done *write, ok, gone bool) {
	held := l.items[done.key]
	if held == nil || done.part >= len(held.parts) {
		return
	}

	part := held.parts[done.part]

	switch {
	case gone:
		// never write a smaller map than one that was written: the part keeps its totals and its version, is not
		// written again and is not sealed; what it stored earlier stays stored
		part.dropped = true
		part.dirty = false
		part.changed = false

		l.stats.Refused++
	case !ok:
		part.dirty = true
	case done.seal:
		part.sealed = !part.dirty

		if held.allSealed() {
			l.forget(done.key)
		}
	case !part.changed:
		part.dirty = false
	}
}

// allSealed reports whether every part was sealed after its last change, or was dropped.
func (p *packed) allSealed() bool {
	for _, part := range p.parts {
		if part.dropped {
			continue
		}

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

	// a use that came in while this write was out is newer than what was written: it stays dirty
	if held.at == done.at && held.expire.Equal(done.expire) {
		held.dirty = false
	}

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
