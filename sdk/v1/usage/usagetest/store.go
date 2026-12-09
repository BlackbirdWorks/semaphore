// Package usagetest is test support for code that reads flag usage: an in-memory [usage.Store] and a contract suite
// that every adapter must pass. It imports package testing, so a product binary must not import it.
package usagetest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	hour = time.Hour
	day  = 24 * time.Hour
)

// Seeder adds usage to a store the way the writer would: the count goes to the hourly and the daily bucket of the
// instant, and the last use of the flag moves forward (never back).
type Seeder interface {
	Add(flag usage.Flag, at time.Time, count int64)
}

type entry struct {
	hour, day map[time.Time]int64
	last      time.Time
}

// Store is an in-memory [usage.Store]. It is safe for concurrent use.
type Store struct {
	sets map[string]map[string]*entry
	err  error
	mu   sync.Mutex
}

var (
	_ usage.Store = (*Store)(nil)
	_ Seeder      = (*Store)(nil)
)

// NewStore returns an empty store.
func NewStore() *Store { return &Store{sets: map[string]map[string]*entry{}} }

// Add records count uses of the flag at the instant (UTC), like the exporter: hourly and daily buckets, last use.
func (s *Store) Add(flag usage.Flag, when time.Time, count int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	set := s.sets[flag.FlagSet]
	if set == nil {
		set = map[string]*entry{}
		s.sets[flag.FlagSet] = set
	}

	held := set[flag.Key]
	if held == nil {
		held = &entry{hour: map[time.Time]int64{}, day: map[time.Time]int64{}}
		set[flag.Key] = held
	}

	when = when.UTC()
	held.hour[when.Truncate(hour)] += count
	held.day[when.Truncate(day)] += count

	if when.Truncate(time.Second).After(held.last) {
		held.last = when.Truncate(time.Second)
	}
}

// FailWith makes every following call return err; nil makes the store answer again.
func (s *Store) FailWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.err = err
}

// Counts implements [usage.Store].
func (s *Store) Counts(
	ctx context.Context, flagSet string, res usage.Granularity, from, until time.Time, keys []string,
) ([]usage.KeySeries, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.fail(ctx)
	if err != nil {
		return nil, err
	}

	if !from.Before(until) {
		return nil, usage.ErrInvalidPeriod
	}

	set := s.sets[flagSet]
	step := res.Step()
	from, until = res.Align(from, until)

	pick := func(held *entry) map[time.Time]int64 {
		if res == usage.Day {
			return held.day
		}

		return held.hour
	}

	fill := func(key string) (usage.KeySeries, bool) {
		series := usage.KeySeries{Key: key}
		found := false

		for at := from; at.Before(until); at = at.Add(step) {
			bucket := usage.Bucket{Start: at}

			if held := set[key]; held != nil {
				count, ok := pick(held)[at]
				bucket.Count, found = count, found || ok
			}

			series.Buckets = append(series.Buckets, bucket)
		}

		return series, found
	}

	var out []usage.KeySeries

	if len(keys) > 0 {
		for _, key := range keys {
			series, _ := fill(key)
			out = append(out, series)
		}

		return out, nil
	}

	for _, key := range slices.Sorted(maps.Keys(set)) {
		if series, found := fill(key); found {
			out = append(out, series)
		}
	}

	return out, nil
}

// LastUsed implements [usage.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]usage.KeyLastUsed, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.fail(ctx)
	if err != nil {
		return nil, err
	}

	set := s.sets[flagSet]

	var out []usage.KeyLastUsed

	if len(keys) == 0 {
		for _, key := range slices.Sorted(maps.Keys(set)) {
			out = append(out, usage.KeyLastUsed{Key: key, At: set[key].last, Seen: true})
		}

		return out, nil
	}

	for _, key := range keys {
		if held := set[key]; held != nil {
			out = append(out, usage.KeyLastUsed{Key: key, At: held.last, Seen: true})
		} else {
			out = append(out, usage.KeyLastUsed{Key: key})
		}
	}

	return out, nil
}

// Scan implements [usage.Store].
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page usage.Page) (usage.KeyPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.fail(ctx)
	if err != nil {
		return usage.KeyPage{}, err
	}

	limit, err := page.Size()
	if err != nil {
		return usage.KeyPage{}, fmt.Errorf("usagetest: scan: %w", err)
	}

	paged := page.Cursor != ""

	var (
		afterAt  int64
		afterKey string
	)

	if paged {
		afterAt, afterKey, err = store.ParseCursor(flagSet, page.Cursor)
	}

	if err != nil {
		return usage.KeyPage{}, fmt.Errorf("usagetest: scan: %w", err)
	}

	endSec := before.UTC().Unix()

	var all []usage.KeyLastUsed

	for key, held := range s.sets[flagSet] {
		atSec := held.last.Unix()
		if atSec < endSec && (!paged || atSec > afterAt || (atSec == afterAt && key > afterKey)) {
			all = append(all, usage.KeyLastUsed{Key: key, At: held.last, Seen: true})
		}
	}

	slices.SortFunc(all, func(left, right usage.KeyLastUsed) int {
		if c := left.At.Compare(right.At); c != 0 {
			return c
		}

		return strings.Compare(left.Key, right.Key)
	})

	out := usage.KeyPage{Keys: all[:min(limit, len(all))]}
	if len(all) > limit {
		out.Next = store.EncodeCursor(flagSet, out.Keys[limit-1].At.Unix(), out.Keys[limit-1].Key)
	}

	return out, nil
}

// fail is the injected error, or the cancellation of the context.
func (s *Store) fail(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("usagetest: %w", err)
	}

	return s.err
}
