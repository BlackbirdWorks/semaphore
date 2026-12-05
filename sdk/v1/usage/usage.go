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
	// Resolution is the bucket size of a [Store.Counts] call.
	Resolution = store.Resolution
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

// The resolutions of a [Store.Counts] call.
const (
	// Hourly buckets cover one UTC hour.
	Hourly = store.Hourly
	// Daily buckets cover one UTC day.
	Daily = store.Daily
)

// Errors of the client; test them with [errors.Is].
var (
	// ErrEmptyFlagSet is returned for a selector whose flag set name is empty.
	ErrEmptyFlagSet = errors.New("usage: empty flag set name")
	// ErrEmptyKey is returned for a [Flag] whose key is empty.
	ErrEmptyKey = errors.New("usage: empty flag key")
	// ErrInvalidPage is returned for a negative offset or limit.
	ErrInvalidPage = errors.New("usage: page offset and limit must not be negative")
	// ErrInvalidPeriod is returned when from is not before to (or before now for a "from" query).
	ErrInvalidPeriod = errors.New("usage: period must have from before to")
	// ErrInvalidGranularity is returned for a granularity that is neither [Hour] nor [Day].
	ErrInvalidGranularity = errors.New("usage: unknown granularity")
	// ErrResolutionUnavailable is returned when the retention told to the client says that the buckets the call needs
	// are off.
	ErrResolutionUnavailable = errors.New("usage: no buckets of the needed resolution")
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

// FlagTotal is the count of a flag over [From, To): the effective period, rounded outward to whole buckets.
type FlagTotal struct {
	Flag     Flag
	Count    int64
	From, To time.Time
}

// FlagSeries is the buckets of a flag in time order, zero-filled.
type FlagSeries struct {
	Flag    Flag
	Buckets []Bucket
}

// FlagLastUsed is the last use of a flag; Seen is false (and At zero) for a flag the store has no last use for.
type FlagLastUsed struct {
	Flag Flag
	At   time.Time
	Seen bool
}

// FlagPage is a page of flags last used before an instant, oldest first. Next is the offset of the following page and
// is meaningful only when More is true.
type FlagPage struct {
	Flags []FlagLastUsed
	Next  int
	More  bool
}

// Granularity is the size of the buckets of [Reader.SeriesBetween].
type Granularity int

// The granularities.
const (
	// Hour gives one point per UTC hour.
	Hour Granularity = iota + 1
	// Day gives one point per UTC day.
	Day
)

// String is the name used in APIs: "hour" or "day".
func (g Granularity) String() string {
	switch g {
	case Hour:
		return "hour"
	case Day:
		return "day"
	}

	return fmt.Sprintf("granularity(%d)", int(g))
}

// ParseGranularity reads "hour" or "day".
func ParseGranularity(text string) (Granularity, error) {
	switch text {
	case "hour":
		return Hour, nil
	case "day":
		return Day, nil
	}

	return 0, fmt.Errorf("%w: %q", ErrInvalidGranularity, text)
}

// ResolutionName says which buckets answered a window.
type ResolutionName string

// The names.
const (
	// ResolutionHour: every bucket was hourly.
	ResolutionHour ResolutionName = "hour"
	// ResolutionMixed: whole days came from daily buckets, the edges from hourly buckets.
	ResolutionMixed ResolutionName = "mixed"
	// ResolutionDay: every bucket was daily; the period was rounded outward to whole days.
	ResolutionDay ResolutionName = "day"
)

// Period is a span of UTC time, From included and To excluded.
type Period struct {
	From, To time.Time
}

// Window is the answer of [Reader.FlagsBetween].
type Window struct {
	// Totals has one entry per selected flag, in the order of the selectors.
	Totals []FlagTotal
	// Period is the effective period: the asked one rounded outward to whole hours (or days).
	Period Period
	// Resolution says which buckets answered.
	Resolution ResolutionName
	// Partial is true when the retention told to the client says that a bucket of the period may have expired, so a
	// count can be too low. It is never true when no retention was told.
	Partial bool
}

// SeriesWindow is the answer of [Reader.SeriesBetween].
type SeriesWindow struct {
	// Series has one entry per selected flag, in the order of the selectors.
	Series []FlagSeries
	// Period is the effective period: the asked one rounded outward to whole buckets.
	Period Period
	// Granularity is the size of every bucket.
	Granularity Granularity
	// Partial is true when a bucket of the period may have expired (see [Window.Partial]).
	Partial bool
}

// Reader reads flag usage. [Client] implements it; a test of a caller can implement it by hand or use a [Client] on
// the in-memory store of package usagetest.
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
	// UnusedSince lists the flags of the set last used before the instant, oldest first. Only flags used at least
	// once and not yet pruned by the writer can be listed: see [Reader.NeverUsed].
	UnusedSince(ctx context.Context, flagSet FlagSet, since time.Time, page Page) (FlagPage, error)
	// NeverUsed returns those of the known flags that the store has no last use for (never evaluated, or pruned),
	// in the order given.
	NeverUsed(ctx context.Context, known ...Flag) ([]Flag, error)
}
