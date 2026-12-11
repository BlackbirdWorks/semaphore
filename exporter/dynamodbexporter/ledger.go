package dynamodbexporter

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
)

const (
	// lateness is how long after its end a bucket keeps the running totals of this writer. A record of a bucket that
	// is older than that goes the late way (see [ledger.plan]). Together with the number of flags it bounds the memory
	// of the ledger: at most two hourly and two daily buckets are open at any time, and each is held for one hour
	// after its end at most.
	lateness = time.Hour
	// writerBytes is the number of random bytes of the identity of a writer: 96 bits, so that the writers of one
	// bucket (hundreds) never meet.
	writerBytes = 12
	// firstGeneration is the generation part of the writer key of the normal way: the late way uses the numbers above.
	firstGeneration = 0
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

// counter is one write of a flush: the absolute total of this writer in one bucket, which is base (what the writer has
// counted and the store holds) plus delta (the count of this delivery), and the key part that names the writer.
type counter struct {
	expire time.Time
	// delivery names the delivery of the flush: a hash of its first record. A repeat of the flush starts with the same
	// record, so it has the same name; a flush after the records were dropped starts with another.
	delivery string
	writer   string
	key      bucketKey
	base     int64
	delta    int64
}

func (c *counter) late() bool { return c.key.generation != 0 }

// ledger is what one exporter knows of what it wrote: the running total of each flag in each bucket that is not past
// its end plus [lateness]. Its methods are called under the lock of the exporter's flush.
type ledger struct {
	totals map[bucketKey]int64
	// failed holds the keys of the normal way of the last flush that failed: the manager sends the same records again,
	// so these keys keep the normal way (and the totals they were staged from) even when the bucket is past its
	// lateness by then.
	failed map[bucketKey]struct{}
	writer string
	// generation is the number of flushes that made late writes: it names the next one. It moves only when a flush
	// that has late writes succeeded, so that the repeat of a failed flush writes the same keys.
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

func (l *ledger) writerKey(generation uint32) string {
	return fmt.Sprintf("%s%08x", l.writer, generation)
}

// tracked is the number of running totals held.
func (l *ledger) tracked() int { return len(l.totals) }

// evict drops the totals of the buckets that are past their end plus [lateness]. The keys of a failed flush stay (the
// repeat starts from them), and so do the late ones (they are dropped when their flush is committed).
func (l *ledger) evict(now time.Time) {
	for k := range l.totals {
		_, failed := l.failed[k]
		if k.generation == 0 && !failed && !now.Before(bucketEnd(k).Add(lateness)) {
			delete(l.totals, k)
		}
	}
}

// rebase takes a total that the store holds and this writer has not counted (a write of a flush whose records were
// dropped afterwards) as counted: later writes start from it.
func (l *ledger) rebase(k bucketKey, stored int64) {
	if l.totals == nil {
		l.totals = map[bucketKey]int64{}
	}

	l.totals[k] = stored
}

func bucketEnd(k bucketKey) time.Time {
	span := time.Hour
	if k.day {
		span = 24 * time.Hour
	}

	return time.Unix(k.start, 0).Add(span)
}

// plan makes the counter writes of one flush from the batch (the counts of THIS flush): the total of a bucket that is
// still held is its running total plus the count, written in full (the keys are the normal writer key). A bucket that
// is past its end plus [lateness] and that no earlier failed flush wrote is the late way: the count alone is written
// under a writer key of the next generation, which no write of this writer has used, and nothing of it is kept.
// Nothing changes in the ledger until [ledger.commit].
func (l *ledger) plan(now time.Time, batch usagefold.Batch, delivery string) ([]counter, error) {
	_, err := l.identity()
	if err != nil {
		return nil, err
	}

	l.evict(now)

	var out []counter

	for _, name := range batch.SetNames() {
		if !dynamoschema.HoldableSet(name) {
			continue
		}

		set := batch.Sets[name]
		out = l.planBuckets(out, now, delivery, name, set.Hours, false)
		out = l.planBuckets(out, now, delivery, name, set.Days, true)
	}

	return out, nil
}

func (l *ledger) planBuckets(
	out []counter, now time.Time, delivery, set string, buckets []usagefold.Bucket, day bool,
) []counter {
	for _, bucket := range buckets {
		for _, flag := range bucket.FlagKeys() {
			if !dynamoschema.HoldableFlag(flag) {
				continue
			}

			key := bucketKey{set: set, flag: flag, start: bucket.Start.Unix(), day: day}
			_, retry := l.failed[key]

			if !retry && !now.Before(bucketEnd(key).Add(lateness)) {
				key.generation = l.generation + 1
			}

			made := counter{
				key: key, expire: bucket.ExpireAt, delta: bucket.Counts[flag], delivery: delivery,
				base: l.totals[key], writer: l.writerKey(key.generation),
			}

			out = append(out, made)
		}
	}

	return out
}

// commit takes a plan whose flush succeeded into the ledger. The late ones keep nothing.
func (l *ledger) commit(plan []counter) {
	if l.totals == nil {
		l.totals = map[bucketKey]int64{}
	}

	late := false

	for i := range plan {
		c := &plan[i]
		if c.late() {
			late = true

			continue
		}

		l.totals[c.key] = c.base + c.delta
	}

	if late {
		l.generation++

		for k := range l.totals {
			if k.generation != 0 {
				delete(l.totals, k)
			}
		}
	}

	l.failed = nil
}

// fail notes the keys of a plan whose flush failed: some of its writes may have been applied.
func (l *ledger) fail(plan []counter) {
	if l.failed == nil {
		l.failed = map[bucketKey]struct{}{}
	}

	for i := range plan {
		if !plan[i].late() {
			l.failed[plan[i].key] = struct{}{}
		}
	}
}

// deliveryOf names the delivery of a flush by its first record: the manager keeps the records in order and sends the
// ones that failed again at the head of the next batch, so a repeat starts with the same record, while a flush after
// the manager dropped records starts with another one.
func deliveryOf(first exporter.ExportableEvent) string {
	sum := fnv.New64a()

	_, _ = fmt.Fprintf(sum, "%d\x00%s\x00%s", first.GetCreationDate(), first.GetUserKey(), first.GetKey())

	return fmt.Sprintf("%016x", sum.Sum64())
}
