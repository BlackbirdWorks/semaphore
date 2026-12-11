package dynamodbexporter

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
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
)

// bucketKey is one running total: a flag in one bucket of one flag set.
type bucketKey struct {
	set   string
	flag  string
	start int64
	// generation is 0 for the normal writer key and the number of the late write for the late way.
	generation uint32
	day        bool
}

// total is the running total of one key. Clean means the store holds it (or a larger total of this writer).
type total struct {
	expire time.Time
	// since is when the key was made in memory: with the end of its bucket it dates the age cap.
	since time.Time
	count int64
	dirty bool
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

// write is one counter write of a flush: the absolute total of one key. A seal is the last write of a closed bucket.
type write struct {
	key bucketKey
	// expire is the expiry of the item in Unix seconds.
	expire int64
	total  int64
	seal   bool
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

// ledger is what one exporter knows of what it counted: the running total of each flag in each bucket that is not past
// its end plus [lateness], whether the store holds it, and the last uses not written yet. The exporter owns the
// counts: a record is absorbed once, whatever happens to the writes. Its methods are called under the lock of the
// exporter's flush.
type ledger struct {
	totals map[bucketKey]*total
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
	out.Tracked = len(l.totals)

	out.Dirty = l.remaining()

	return out
}

func bucketEnd(key bucketKey) time.Time {
	span := time.Hour
	if key.day {
		span = hoursPerDay * time.Hour
	}

	return time.Unix(key.start, 0).Add(span)
}

func closed(key bucketKey, now time.Time) bool { return !now.Before(bucketEnd(key).Add(lateness)) }

// absorb counts every record of the batch into the running totals and marks the keys dirty. A bucket that is closed
// and has no total in memory takes the late way: a fresh key under the next generation, which no write of this writer
// has used. It returns the number of flags that DynamoDB cannot hold (left out).
func (l *ledger) absorb(now time.Time, batch usagefold.Batch) (int, error) {
	_, err := l.identity()
	if err != nil {
		return 0, err
	}

	if l.totals == nil {
		l.totals = map[bucketKey]*total{}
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

			key := bucketKey{set: set, flag: flag, start: bucket.Start.Unix(), day: day}

			held := l.totals[key]
			if held == nil && closed(key, now) {
				key.generation = late
				usedLate = true
				held = l.totals[key]
			}

			if held == nil {
				held = &total{since: now}
				l.totals[key] = held
			}

			held.count += bucket.Counts[flag]
			held.expire = bucket.ExpireAt
			held.dirty = true
		}
	}

	return usedLate
}

// plan lists what a flush writes: every dirty total, the seal of every closed clean total, and the last uses that are
// due. It first drops the totals that are past the age cap. With final set (the close of the exporter) every dirty
// last use is due, and no seal is made.
func (l *ledger) plan(now time.Time, final bool) ([]write, []lastWrite) {
	l.age(now)

	var writes []write

	for key, held := range l.totals {
		switch {
		case held.dirty:
			writes = append(writes, write{key: key, total: held.count, expire: held.expire.Unix()})
		case !final && key.generation == 0 && closed(key, now):
			writes = append(writes, write{key: key, total: held.count, expire: held.expire.Unix(), seal: true})
		}
	}

	slices.SortFunc(writes, compareWrites)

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

	return writes, lasts
}

func compareWrites(a, b write) int {
	return cmp.Or(
		cmp.Compare(a.key.set, b.key.set), compareBool(a.key.day, b.key.day), cmp.Compare(a.key.start, b.key.start),
		cmp.Compare(a.key.flag, b.key.flag), cmp.Compare(a.key.generation, b.key.generation),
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

// age drops the dirty totals whose bucket closed, and which were held, for longer than [maxDirtyAge].
func (l *ledger) age(now time.Time) {
	for key, held := range l.totals {
		if !held.dirty {
			continue
		}

		from := bucketEnd(key)
		if held.since.After(from) {
			from = held.since
		}

		if now.Sub(from) >= maxDirtyAge {
			delete(l.totals, key)
			l.stats.Aged++
		}
	}
}

// settleCounter takes the answer to one counter write. ok is true when the store holds the total (or a larger total of
// this writer); gone is true when the item was refused for good and is dropped.
func (l *ledger) settleCounter(done *write, ok, gone bool) {
	held := l.totals[done.key]
	if held == nil {
		return
	}

	switch {
	case gone:
		delete(l.totals, done.key)

		l.stats.Refused++
	case !ok:
		held.dirty = true
	case done.seal || done.key.generation != 0:
		// the total that was written is the one the key holds, unless a record came in meanwhile (not possible under the
		// lock of the flush)
		delete(l.totals, done.key)
	default:
		held.dirty = false
	}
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

// unwritten is the number of totals and last uses that are still dirty.
func (l *ledger) unwritten() int {
	count := 0

	for _, held := range l.last {
		if held.dirty {
			count++
		}
	}

	return count + l.remaining()
}

// remaining is the number of totals that are still dirty.
func (l *ledger) remaining() int {
	count := 0

	for _, held := range l.totals {
		if held.dirty {
			count++
		}
	}

	return count
}
