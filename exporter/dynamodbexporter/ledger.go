package dynamodbexporter

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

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
	day   bool
}

// counter is one write of a flush: the absolute total of this writer in one bucket and the key part that names the
// writer.
type counter struct {
	expire time.Time
	writer string
	key    bucketKey
	total  int64
	late   bool
}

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

// evict drops the totals of the buckets that are past their end plus [lateness].
func (l *ledger) evict(now time.Time) {
	for k := range l.totals {
		if !now.Before(bucketEnd(k).Add(lateness)) {
			delete(l.totals, k)
		}
	}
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
func (l *ledger) plan(now time.Time, batch usagefold.Batch) ([]counter, error) {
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
		out = l.planBuckets(out, now, name, set.Hours, false)
		out = l.planBuckets(out, now, name, set.Days, true)
	}

	return out, nil
}

func (l *ledger) planBuckets(
	out []counter, now time.Time, set string, buckets []usagefold.Bucket, day bool,
) []counter {
	for _, bucket := range buckets {
		for _, flag := range bucket.FlagKeys() {
			if !dynamoschema.HoldableFlag(flag) {
				continue
			}

			key := bucketKey{set: set, flag: flag, start: bucket.Start.Unix(), day: day}
			made := counter{key: key, expire: bucket.ExpireAt, total: bucket.Counts[flag]}
			_, retry := l.failed[key]

			if !retry && !now.Before(bucketEnd(key).Add(lateness)) {
				made.late = true
				made.writer = l.writerKey(l.generation + 1)
			} else {
				made.total += l.totals[key]
				made.writer = l.writerKey(firstGeneration)
			}

			out = append(out, made)
		}
	}

	return out
}

// commit takes a plan whose flush succeeded into the ledger.
func (l *ledger) commit(plan []counter) {
	if l.totals == nil {
		l.totals = map[bucketKey]int64{}
	}

	late := false

	for _, c := range plan {
		if c.late {
			late = true

			continue
		}

		l.totals[c.key] = c.total
	}

	if late {
		l.generation++
	}

	l.failed = nil
}

// fail notes the keys of a plan whose flush failed: some of its writes may have been applied.
func (l *ledger) fail(plan []counter) {
	if l.failed == nil {
		l.failed = map[bucketKey]struct{}{}
	}

	for _, c := range plan {
		if !c.late {
			l.failed[c.key] = struct{}{}
		}
	}
}
