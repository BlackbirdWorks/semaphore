package usage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// The port of an adapter and its data types, re-exported so that a caller imports only this package.
type (
	// Store is the port that an adapter implements; see [store.Store].
	Store = store.Store
	// Granularity is the bucket size of a call: [Hour] or [Day].
	Granularity = store.Granularity
	// Bucket is the count of one bucket.
	Bucket = store.Bucket
	// KeySeries is the buckets of one flag key.
	KeySeries = store.KeySeries
	// KeyLastUsed is the last use of one flag key.
	KeyLastUsed = store.KeyLastUsed
	// Page selects a window of a list.
	Page = store.Page
	// KeyPage is a page of keys last used before an instant.
	KeyPage = store.KeyPage
)

// The granularities.
const (
	// Hour buckets cover one UTC hour.
	Hour = store.Hour
	// Day buckets cover one UTC day.
	Day = store.Day
)

// Paging of [Reader.UnusedSince], see [store.Page].
const (
	// DefaultPageLimit is the page size for a zero [Page.Limit].
	DefaultPageLimit = store.DefaultPageLimit
	// MaxPageLimit is the largest page; a larger limit is clamped to it.
	MaxPageLimit = store.MaxPageLimit
)

// ParseGranularity reads "hour" or "day".
func ParseGranularity(text string) (Granularity, error) {
	gran, err := store.ParseGranularity(text)
	if err != nil {
		return 0, fmt.Errorf("usage: %w", err)
	}

	return gran, nil
}

// Errors of the client; test them with [errors.Is].
var (
	// ErrEmptyFlagSet is returned for a selector whose flag set name is empty.
	ErrEmptyFlagSet = errors.New("usage: empty flag set name")
	// ErrEmptyKey is returned for a [Flag] whose key is empty.
	ErrEmptyKey = errors.New("usage: empty flag key")
	// ErrInvalidPage is returned for a negative limit or a cursor that a call did not hand out.
	ErrInvalidPage = store.ErrInvalidPage
	// ErrInvalidPeriod is returned when from is not before to (or before now for a "from" query).
	ErrInvalidPeriod = errors.New("usage: period must have from before to")
	// ErrInvalidGranularity is returned for a granularity that is neither [Hour] nor [Day].
	ErrInvalidGranularity = store.ErrInvalidGranularity
	// ErrResolutionUnavailable is returned when the retention told to the client says that the buckets the call needs
	// are off.
	ErrResolutionUnavailable = errors.New("usage: no buckets of the needed resolution")
	// ErrPeriodTooLarge is returned when a series of a whole flag set asks for more than [MaxWholeSetBuckets] buckets.
	ErrPeriodTooLarge = errors.New("usage: period too large for a whole flag set")
	// ErrStore wraps a failure of the store: a connection, a timeout, an error answer. The cause is wrapped too.
	ErrStore = errors.New("usage: store failed")
)

// Selector names flags in a call: a [Flag] is one flag, a [FlagSet] is every flag of a set that has usage data. The
// interface is sealed: only this package implements it.
type Selector interface {
	selector()
}

// Flag is one flag of one flag set.
type Flag struct {
	FlagSet, Key string
}

// FlagSet is every flag of a flag set that has usage data in the store.
type FlagSet struct {
	Name string
}

func (Flag) selector()    {}
func (FlagSet) selector() {}

// Reader reads flag usage. [Client] implements it. Outside the tests of this module, do not write a fake of it by
// hand: use usage.New(usagetest.NewStore()) and seed it, so a method added to Reader later does not break the test.
//
// A call with no selector returns an empty result and makes no store call. Results follow the order of the selectors,
// one entry per selected flag (a [Flag] gives exactly one entry, zero count when there is no data; a [FlagSet] gives
// one entry per flag with usage data, sorted by key); duplicates give duplicates.
type Reader interface {
	// FlagsFrom is the count of each selected flag from the instant until now. Buckets are hourly when the instant is
	// inside the hourly retention, daily buckets answer the part the hourly ones cannot; the first bucket is counted
	// whole, so the period is rounded outward ([FlagTotal.From] says to what). See [Reader.FlagsBetween].
	FlagsFrom(ctx context.Context, from time.Time, sel ...Selector) ([]FlagTotal, error)
	// FlagsHourly is every hourly bucket in the hourly retention, zero-filled, for each selected flag.
	FlagsHourly(ctx context.Context, sel ...Selector) ([]FlagSeries, error)
	// FlagsDaily is every daily bucket in the daily retention, zero-filled, for each selected flag.
	FlagsDaily(ctx context.Context, sel ...Selector) ([]FlagSeries, error)
	// FlagsBetween is [Reader.FlagsFrom] for [from, to): the window also says the effective period, which buckets
	// answered and whether some may have expired. The relay's ops API answers from it.
	FlagsBetween(ctx context.Context, from, to time.Time, sel ...Selector) (Window, error)
	// SeriesBetween is the zero-filled buckets of [from, to) at the granularity for each selected flag.
	SeriesBetween(ctx context.Context, from, to time.Time, gran Granularity, sel ...Selector) (SeriesWindow, error)
	// LastUsed is the last use of each selected flag.
	LastUsed(ctx context.Context, sel ...Selector) ([]FlagLastUsed, error)
	// UnusedSince lists the flags of the set last used before the instant, oldest first (then by key), one page at a
	// time: pass [FlagPage.Next] as [Page.Cursor] for the next page; a page is stable under writes between calls.
	// Last uses have whole-second precision. Only flags used at least once and not yet pruned by the writer can be
	// listed: see [Reader.NeverUsed].
	UnusedSince(ctx context.Context, flagSet FlagSet, since time.Time, page Page) (FlagPage, error)
	// Horizon is the oldest instant that the last-use data can still tell about: a flag that is absent from
	// [Reader.NeverUsed] answers, or from [Reader.UnusedSince] pages, was not used since the horizon at most, and
	// anything older is unknown. The zero time means "unknown": the writer never prunes, or the client was not told
	// that it does (see [WithLastUsedRetention]).
	Horizon(ctx context.Context) (time.Time, error)
	// NeverUsed returns those of the known flags that the store has no last use for (never evaluated, or pruned: not
	// used since [Reader.Horizon] at most), in the order given.
	NeverUsed(ctx context.Context, known ...Flag) ([]Flag, error)
}
