package usagefold

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
)

// Errors of the fold.
var (
	// ErrUnsupportedEvent is returned for an event that is not a usage record.
	ErrUnsupportedEvent = errors.New("usagefold: only usage records are exported")
	// ErrBadRecord is returned for a usage record whose lastUsed is not an RFC 3339 instant.
	ErrBadRecord = errors.New("usagefold: unreadable usage record")
)

// Defaults of the usage exporters, used by the relay when the entry does not set them.
const (
	DefaultHourlyRetention = 7 * 24 * time.Hour
	DefaultDailyRetention  = 30 * 24 * time.Hour
	// DefaultLastUsedRetention is how long the "last use" of a flag is kept after its last use: 365 days.
	DefaultLastUsedRetention = 365 * 24 * time.Hour
)

const (
	hour = time.Hour
	day  = 24 * time.Hour
)

// Options say which buckets the fold makes.
type Options struct {
	// HourlyRetention is how long after its end an hourly bucket lives; zero makes no hourly bucket.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero makes no daily bucket.
	DailyRetention time.Duration
}

// Bucket is the counts of one hourly or daily bucket of one flag set.
type Bucket struct {
	// Start is the first instant of the bucket (UTC).
	Start time.Time
	// ExpireAt is the end of the bucket plus the retention of its resolution.
	ExpireAt time.Time
	// Counts is the sum of the counts of each flag key in the bucket.
	Counts map[string]int64
}

// Set is what one flush writes for one flag set.
type Set struct {
	// Last is the newest use of each flag key, in Unix seconds.
	Last map[string]int64
	// Hours are the hourly buckets, oldest first.
	Hours []Bucket
	// Days are the daily buckets, oldest first.
	Days []Bucket
}

// Batch is what one flush writes, by flag set name.
type Batch struct {
	Sets map[string]*Set
}

// Fold folds the events into a batch. A record with a count of zero or less is skipped. An event that is not a usage
// record, or a record whose lastUsed cannot be read, fails the whole fold.
func Fold(events []exporter.ExportableEvent, opts Options) (Batch, error) {
	acc := map[string]*accum{}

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
		batch.Sets[name] = &Set{Hours: held.sorted(held.hours), Days: held.sorted(held.days), Last: held.last}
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

func (*accum) sorted(from map[int64]*Bucket) []Bucket {
	out := make([]Bucket, 0, len(from))
	for _, held := range from {
		out = append(out, *held)
	}

	slices.SortFunc(out, func(a, b Bucket) int { return a.Start.Compare(b.Start) })

	return out
}
