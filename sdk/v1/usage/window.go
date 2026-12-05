package usage

import "fmt"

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

// Window is the answer of [Reader.FlagsBetween].
type Window struct {
	// Period is the effective period: the asked one rounded outward to whole hours (or days).
	Period Period
	// Resolution says which buckets answered.
	Resolution ResolutionName
	// Totals has one entry per selected flag, in the order of the selectors.
	Totals []FlagTotal
	// Partial is true when the retention told to the client says that a bucket of the period may have expired, so a
	// count can be too low. It is never true when no retention was told.
	Partial bool
}

// SeriesWindow is the answer of [Reader.SeriesBetween].
type SeriesWindow struct {
	// Period is the effective period: the asked one rounded outward to whole buckets.
	Period Period
	// Series has one entry per selected flag, in the order of the selectors.
	Series []FlagSeries
	// Granularity is the size of every bucket.
	Granularity Granularity
	// Partial is true when a bucket of the period may have expired (see [Window.Partial]).
	Partial bool
}
