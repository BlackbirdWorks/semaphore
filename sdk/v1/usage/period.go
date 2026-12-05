package usage

import (
	"fmt"
	"time"
)

// Granularity is the size of the buckets of a [Reader.Series].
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

// Resolution says which buckets answered a period.
type Resolution string

// The resolutions.
const (
	// ResolutionHour: every bucket was hourly.
	ResolutionHour Resolution = "hour"
	// ResolutionMixed: whole days came from daily buckets, the edges from hourly buckets.
	ResolutionMixed Resolution = "mixed"
	// ResolutionDay: every bucket was daily; the period was rounded outward to whole days.
	ResolutionDay Resolution = "day"
)

// Period is a span of UTC time, From included and To excluded.
type Period struct {
	From, To time.Time
}

// plan is the buckets that answer a period.
type plan struct {
	period     Period
	resolution Resolution
	buckets    []Bucket
	partial    bool
}

// planTotal chooses the buckets of a total for the flag set.
func (r *Reader) planTotal(flagSet string, from, until time.Time) (plan, error) {
	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return plan{}, ErrInvalidPeriod
	}

	now := r.now().UTC()
	hourly := !r.hourly.off() && r.hourlyUsable(from, until, now)
	daily := !r.daily.off()

	switch {
	case hourly && daily:
		return r.mixed(flagSet, from, until, now), nil
	case hourly:
		return r.hours(flagSet, from, until, now, ResolutionHour), nil
	case daily:
		return r.days(flagSet, from, until, now), nil
	}

	return plan{}, ErrResolutionUnavailable
}

// hourlyUsable: with a known retention, hourly buckets answer the edges only when the first edge hour is not expired;
// otherwise the daily buckets answer (a wider period, honestly named).
func (r *Reader) hourlyUsable(from, _, now time.Time) bool {
	if !r.hourly.known || r.daily.off() {
		return true
	}

	return !r.hourly.expired(from.Truncate(hour).Add(hour), now)
}

func (r *Reader) hours(flagSet string, from, to, now time.Time, res Resolution) plan {
	start, end := from.Truncate(hour), ceil(to, hour)
	out := plan{period: Period{From: start, To: end}, resolution: res}

	for at := start; at.Before(end); at = at.Add(hour) {
		held := r.layout.HourBucket(flagSet, at)
		out.buckets = append(out.buckets, held)
		out.partial = out.partial || r.hourly.expired(held.End, now)
	}

	return out
}

func (r *Reader) days(flagSet string, from, to, now time.Time) plan {
	start, end := from.Truncate(day), ceil(to, day)
	out := plan{period: Period{From: start, To: end}, resolution: ResolutionDay}

	for at := start; at.Before(end); at = at.Add(day) {
		held := r.layout.DayBucket(flagSet, at)
		out.buckets = append(out.buckets, held)
		out.partial = out.partial || r.daily.expired(held.End, now)
	}

	return out
}

// mixed reads whole days from daily buckets and the edges from hourly ones.
func (r *Reader) mixed(flagSet string, from, to, now time.Time) plan {
	start, end := from.Truncate(hour), ceil(to, hour)
	firstDay, lastDay := ceil(start, day), end.Truncate(day)

	if firstDay.After(lastDay) || firstDay.Equal(lastDay) {
		return r.hours(flagSet, from, to, now, ResolutionHour)
	}

	out := plan{period: Period{From: start, To: end}, resolution: ResolutionMixed}

	for at := start; at.Before(firstDay); at = at.Add(hour) {
		out.buckets = append(out.buckets, r.layout.HourBucket(flagSet, at))
	}

	for at := firstDay; at.Before(lastDay); at = at.Add(day) {
		out.buckets = append(out.buckets, r.layout.DayBucket(flagSet, at))
	}

	for at := lastDay; at.Before(end); at = at.Add(hour) {
		out.buckets = append(out.buckets, r.layout.HourBucket(flagSet, at))
	}

	hourly := false

	for _, held := range out.buckets {
		isDay := held.End.Sub(held.Start) == day
		hourly = hourly || !isDay

		expired := r.hourly.expired(held.End, now)
		if isDay {
			expired = r.daily.expired(held.End, now)
		}

		out.partial = out.partial || expired
	}

	if !hourly {
		out.resolution = ResolutionDay
	}

	return out
}

// planSeries chooses the buckets of a series: one bucket per point.
func (r *Reader) planSeries(flagSet string, from, until time.Time, gran Granularity) (plan, error) {
	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return plan{}, ErrInvalidPeriod
	}

	now := r.now().UTC()

	switch gran {
	case Hour:
		if r.hourly.off() {
			return plan{}, ErrResolutionUnavailable
		}

		return r.hours(flagSet, from, until, now, ResolutionHour), nil
	case Day:
		if r.daily.off() {
			return plan{}, ErrResolutionUnavailable
		}

		return r.days(flagSet, from, until, now), nil
	}

	return plan{}, fmt.Errorf("%w: %d", ErrInvalidGranularity, int(gran))
}

// ceil rounds up to a multiple of d since the epoch (UTC).
func ceil(at time.Time, step time.Duration) time.Time {
	down := at.Truncate(step)
	if down.Equal(at) {
		return down
	}

	return down.Add(step)
}
