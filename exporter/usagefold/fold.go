package usagefold

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// Errors of the fold. They are the only sentinels of the usage exporters: an exporter wraps them with its own prefix
// ("valkeyexporter: %w") and a caller matches them with [errors.Is]. The texts carry no prefix of their own.
var (
	// ErrUnsupportedEvent is returned for an event that is not a usage record.
	ErrUnsupportedEvent = errors.New("only usage records are exported")
	// ErrBadRecord is returned for a usage record whose lastUsed is not an RFC 3339 instant.
	ErrBadRecord = errors.New("unreadable usage record")
)

// Defaults of the usage exporters, used by the relay when the entry does not set them. They are the constants of the
// reader ([usage.DefaultHourlyRetention] and its siblings), so the two sides cannot drift.
const (
	DefaultHourlyRetention = usage.DefaultHourlyRetention
	DefaultDailyRetention  = usage.DefaultDailyRetention
	// DefaultLastUsedRetention is how long the "last use" of a flag is kept after its last use: 365 days.
	DefaultLastUsedRetention = usage.DefaultLastUsedRetention
)

const (
	hour = time.Hour
	day  = 24 * time.Hour
)

// Options say which buckets the fold makes. The zero value makes no hourly and no daily bucket (a retention of zero
// or less is off) and keeps the last use for ever: every set then holds only Last, and a store writes nothing for the
// empty Hours and Days without looking at the options again. Having both kinds of bucket off is the caller's to
// refuse: the relay refuses it when it reads the entry; the fold accepts it.
type Options struct {
	// Now is the clock of the expiry of the last use; nil takes [clock.Now].
	Now func() time.Time
	// HourlyRetention is how long after its end an hourly bucket lives; zero makes no hourly bucket.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero makes no daily bucket.
	DailyRetention time.Duration
	// LastUsedRetention is how long the last use of a flag is kept after the fold ran; zero keeps it for ever.
	LastUsedRetention time.Duration
}

func (o Options) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}

	return clock.Now()
}

// Bucket is the counts of one hourly or daily bucket of one flag set.
type Bucket struct {
	// Start is the first instant of the bucket, an hour or day boundary in UTC.
	Start time.Time
	// ExpireAt is the end of the bucket plus the retention of its resolution, a UTC instant.
	ExpireAt time.Time
	// Counts is the sum of the counts of each flag key in the bucket.
	Counts map[string]int64
}

// FlagKeys are the flag keys of the bucket in bytewise order.
func (b Bucket) FlagKeys() []string { return sortedKeys(b.Counts) }

// Set is what one flush writes for one flag set.
type Set struct {
	// Last is the newest use of each flag key, in whole Unix seconds.
	Last map[string]int64
	// LastExpireAt is when the last use entries expire: the time of the fold plus the last-use retention, in UTC.
	// The zero time means they never expire (a retention of zero).
	LastExpireAt time.Time
	// Hours are the hourly buckets, oldest first.
	Hours []Bucket
	// Days are the daily buckets, oldest first.
	Days []Bucket
}

// FlagKeys are the flag keys of Last in bytewise order. A nil set has none.
func (s *Set) FlagKeys() []string {
	if s == nil {
		return nil
	}

	return sortedKeys(s.Last)
}

// Partition splits the set into count sets by the part that group gives for each flag key (a number from 0 to count-1;
// another number drops the key). The part holds the flags of its keys with the counts and last uses that the set holds
// for them, and the buckets that have a count of one of them: it is the set that [Fold] makes of the records of those
// flags alone, without reading the records again. A part that holds no flag is nil. A nil set has no parts.
func (s *Set) Partition(count int, group func(flagKey string) int) []*Set {
	if s == nil || count <= 0 {
		return nil
	}

	parts := make([]*Set, count)

	for key, last := range s.Last {
		idx := group(key)
		if idx < 0 || idx >= count {
			continue
		}

		partOf(parts, idx, s).Last[key] = last
	}

	for _, held := range s.Hours {
		for idx, counts := range partCounts(held, count, group) {
			if counts != nil {
				part := partOf(parts, idx, s)
				part.Hours = append(part.Hours, Bucket{Start: held.Start, ExpireAt: held.ExpireAt, Counts: counts})
			}
		}
	}

	for _, held := range s.Days {
		for idx, counts := range partCounts(held, count, group) {
			if counts != nil {
				part := partOf(parts, idx, s)
				part.Days = append(part.Days, Bucket{Start: held.Start, ExpireAt: held.ExpireAt, Counts: counts})
			}
		}
	}

	return parts
}

// partOf is the part at idx; the first use makes it, with the maps sized for an even share of the set.
func partOf(parts []*Set, idx int, from *Set) *Set {
	if parts[idx] == nil {
		parts[idx] = &Set{Last: make(map[string]int64, len(from.Last)/len(parts)+1), LastExpireAt: from.LastExpireAt}
	}

	return parts[idx]
}

// partCounts are the counts of the bucket by the part of their key, in one pass over the bucket; a part that the bucket
// has no count for is nil.
func partCounts(held Bucket, count int, group func(flagKey string) int) []map[string]int64 {
	out := make([]map[string]int64, count)

	for key, total := range held.Counts {
		idx := group(key)
		if idx < 0 || idx >= count {
			continue
		}

		if out[idx] == nil {
			out[idx] = make(map[string]int64, len(held.Counts)/count+1)
		}

		out[idx][key] = total
	}

	return out
}

// sortedKeys are the keys of the map in bytewise order, collected into a slice of the right size from the start. A map
// without keys has no slice (nil), as [slices.Sorted] gives.
func sortedKeys[V any](from map[string]V) []string {
	if len(from) == 0 {
		return nil
	}

	keys := make([]string, 0, len(from))
	for key := range from {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	return keys
}

// Batch is what one flush writes, by flag set name. The caller owns it: the fold keeps no reference to the maps and
// slices it returns. [Fold] never stores a nil set; a nil entry of a batch built by hand is a set with no keys and no
// buckets for the methods of [Set]. Sets holds pointers, so that a method of a set is called on a map element
// (batch.Sets[name].FlagKeys()) and a set is not copied.
type Batch struct {
	Sets map[string]*Set
}

// SetNames are the names of the flag sets in bytewise order.
func (b Batch) SetNames() []string { return slices.Sorted(maps.Keys(b.Sets)) }

// Fold folds the events into a batch. A record with a count of zero or less is skipped. An event that is not a usage
// record, or a record whose lastUsed cannot be read, fails the whole fold.
func Fold(events []exporter.ExportableEvent, opts Options) (Batch, error) {
	acc := map[string]*accum{}

	var lastExpire time.Time
	if opts.LastUsedRetention > 0 {
		lastExpire = opts.now().UTC().Add(opts.LastUsedRetention)
	}

	for _, event := range events {
		rec, ok := event.(*exporter.UsageEvent)
		if !ok {
			return Batch{}, fmt.Errorf("%w: %T", ErrUnsupportedEvent, event)
		}

		if rec.Count <= 0 {
			continue
		}

		used, err := time.Parse(time.RFC3339Nano, rec.LastUsed)
		if err != nil {
			return Batch{}, fmt.Errorf("%w: lastUsed %q", ErrBadRecord, rec.LastUsed)
		}

		used = used.UTC()

		held := acc[rec.FlagSet]
		if held == nil {
			held = &accum{hours: map[int64]*Bucket{}, days: map[int64]*Bucket{}, last: map[string]int64{}}
			acc[rec.FlagSet] = held
		}

		if opts.HourlyRetention > 0 {
			add(held.hours, used.Truncate(hour), hour+opts.HourlyRetention, rec)
		}

		if opts.DailyRetention > 0 {
			add(held.days, used.Truncate(day), day+opts.DailyRetention, rec)
		}

		held.last[rec.Key] = max(held.last[rec.Key], used.Unix())
	}

	batch := Batch{Sets: make(map[string]*Set, len(acc))}
	for name, held := range acc {
		batch.Sets[name] = &Set{
			Hours: sorted(held.hours), Days: sorted(held.days), Last: held.last, LastExpireAt: lastExpire,
		}
	}

	return batch, nil
}

type accum struct {
	hours, days map[int64]*Bucket
	last        map[string]int64
}

// add counts the record in the bucket that starts at start; the bucket expires span after its start.
func add(into map[int64]*Bucket, start time.Time, span time.Duration, rec *exporter.UsageEvent) {
	held := into[start.Unix()]
	if held == nil {
		held = &Bucket{Start: start, ExpireAt: start.Add(span), Counts: map[string]int64{}}
		into[start.Unix()] = held
	}

	held.Counts[rec.Key] += rec.Count
}

func sorted(from map[int64]*Bucket) []Bucket {
	out := make([]Bucket, 0, len(from))
	for _, held := range from {
		out = append(out, *held)
	}

	slices.SortFunc(out, func(a, b Bucket) int { return a.Start.Compare(b.Start) })

	return out
}
