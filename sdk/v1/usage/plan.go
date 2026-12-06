package usage

import (
	"fmt"
	"time"
)

const (
	hour = time.Hour
	day  = 24 * time.Hour
)

// Bounds of one call. A period is clamped to what the store can hold, so a request for year 1 is answered for the
// retained span and says so through Partial and Period.
const (
	// MaxBuckets is the most buckets of one resolution that a call reads for one flag: the period is clamped to
	// the last MaxBuckets buckets (about 416 days of hourly buckets).
	MaxBuckets = 10000
	// MaxWholeSetBuckets is the most buckets of a series that a [FlagSet] selector may ask for (31 days of hourly
	// buckets): a whole set reads every field of every bucket, so a longer series must name its flags with [Flag].
	MaxWholeSetBuckets = 744
)

// segment is a run of buckets of one resolution, [from, to) aligned to it.
type segment struct {
	from, to time.Time
	res      Resolution
}

// count is the number of buckets of the segment.
func (s segment) count() int { return int(s.to.Sub(s.from) / s.res.Step()) }

// starts lists the first instants of the buckets of the segment.
func (s segment) starts() []time.Time {
	step := s.res.Step()
	out := make([]time.Time, 0, s.count())

	for at := s.from; at.Before(s.to); at = at.Add(step) {
		out = append(out, at)
	}

	return out
}

// plan is the buckets that answer a window.
type plan struct {
	period     Period
	resolution ResolutionName
	segments   []segment
	partial    bool
}

// ret is the told retention of a resolution.
func (c *Client) ret(res Resolution) retention {
	if res == Daily {
		return c.daily
	}

	return c.hourly
}

// keep is the retention that bounds a lookback of a resolution: the told one, else the default.
func (c *Client) keep(res Resolution) time.Duration {
	told := c.ret(res)
	if told.known {
		return told.d
	}

	if res == Daily {
		return DefaultDailyRetention
	}

	return DefaultHourlyRetention
}

// bound clamps a period to what can exist for buckets of the resolution: not after now, not before the retention
// (and never more than [MaxBuckets] buckets). It reports whether the start was moved, and whether nothing is left.
func (c *Client) bound(from, until, now time.Time, res Resolution) (time.Time, time.Time, bool) {
	step := res.Step()
	if open := now.Add(time.Hour).Truncate(time.Hour); until.After(open) {
		until = open // the end of the hour that holds now
	}

	lower := now.Add(-min(c.keep(res), MaxBuckets*step)).Truncate(step)
	clamped := from.Before(lower)

	if clamped {
		from = lower
	}

	return from, until, clamped
}

// empty is the plan of a period with nothing left after clamping.
func empty(at time.Time, name ResolutionName) *plan {
	at = at.Truncate(time.Hour)

	return &plan{period: Period{From: at, To: at}, resolution: name, partial: true}
}

// finish sets partial: a bucket may have expired when the first (oldest) bucket of a segment has.
func (c *Client) finish(out *plan, now time.Time) *plan {
	for _, seg := range out.segments {
		if c.ret(seg.res).expired(seg.from.Add(seg.res.Step()), now) {
			out.partial = true
		}
	}

	return out
}

// planTotal chooses the buckets of a total. A period that is not aligned is rounded OUTWARD to whole hours (and to
// whole days when only daily buckets can answer); whole UTC days are read from daily buckets, the edges from hourly.
func (c *Client) planTotal(from, until, now time.Time) (*plan, error) {
	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return nil, ErrInvalidPeriod
	}

	hourly := !c.hourly.off() && c.hourlyUsable(from, now)
	daily := !c.daily.off()

	if !hourly && !daily {
		return nil, ErrResolutionUnavailable
	}

	res, name := Hourly, ResolutionHour
	if daily {
		res, name = Daily, ResolutionDay
	}

	from, until, clamped := c.bound(from, until, now, res)
	if !from.Before(until) {
		return empty(earlier(from, until), name), nil
	}

	out := c.planBounded(from, until, now, hourly, daily)
	out.partial = out.partial || clamped

	return out, nil
}

func (c *Client) planBounded(from, until, now time.Time, hourly, daily bool) *plan {

	switch {
	case hourly && daily:
		return c.finish(c.mixed(from, until), now)
	case hourly:
		return c.finish(single(Hourly, from, until, ResolutionHour), now)
	}

	return c.finish(single(Daily, from, until, ResolutionDay), now)
}

// hourlyUsable: with a known retention, hourly buckets answer the edges only when the first edge hour is not expired;
// otherwise the daily buckets answer (a wider period, honestly named).
func (c *Client) hourlyUsable(from, now time.Time) bool {
	if !c.hourly.known || c.daily.off() {
		return true
	}

	return !c.hourly.expired(from.Truncate(hour).Add(hour), now)
}

func single(res Resolution, from, to time.Time, name ResolutionName) *plan {
	step := res.Step()
	start, end := from.Truncate(step), ceil(to, step)

	return &plan{
		period: Period{From: start, To: end}, resolution: name, segments: []segment{{res: res, from: start, to: end}},
	}
}

// mixed reads whole days from daily buckets and the edges from hourly ones.
func (*Client) mixed(from, to time.Time) *plan {
	start, end := from.Truncate(hour), ceil(to, hour)
	firstDay, lastDay := ceil(start, day), end.Truncate(day)

	if !firstDay.Before(lastDay) {
		return single(Hourly, from, to, ResolutionHour)
	}

	out := &plan{period: Period{From: start, To: end}, resolution: ResolutionMixed}

	if start.Before(firstDay) {
		out.segments = append(out.segments, segment{res: Hourly, from: start, to: firstDay})
	}

	out.segments = append(out.segments, segment{res: Daily, from: firstDay, to: lastDay})

	if lastDay.Before(end) {
		out.segments = append(out.segments, segment{res: Hourly, from: lastDay, to: end})
	}

	if len(out.segments) == 1 {
		out.resolution = ResolutionDay
	}

	return out
}

// planSeries chooses the buckets of a series: one bucket per point. A whole-set selector limits the series to
// [MaxWholeSetBuckets].
func (c *Client) planSeries(from, until, now time.Time, gran Granularity, whole bool) (*plan, error) {
	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return nil, ErrInvalidPeriod
	}

	res, name, off := Hourly, ResolutionHour, c.hourly.off()

	switch gran {
	case Hour:
	case Day:
		res, name, off = Daily, ResolutionDay, c.daily.off()
	default:
		return nil, fmt.Errorf("%w: %d", ErrInvalidGranularity, int(gran))
	}

	if off {
		return nil, ErrResolutionUnavailable
	}

	from, until, clamped := c.bound(from, until, now, res)
	if !from.Before(until) {
		return empty(earlier(from, until), name), nil
	}

	out := c.finish(single(res, from, until, name), now)
	out.partial = out.partial || clamped

	if whole && out.segments[0].count() > MaxWholeSetBuckets {
		return nil, fmt.Errorf("%w: a flag set series is limited to %d buckets, name the flags", ErrPeriodTooLarge,
			MaxWholeSetBuckets)
	}

	return out, nil
}

// ceil rounds up to a multiple of step since the epoch (UTC).
func ceil(at time.Time, step time.Duration) time.Time {
	down := at.Truncate(step)
	if down.Equal(at) {
		return down
	}

	return down.Add(step)
}

// earlier is the one of two instants that comes first.
func earlier(left, right time.Time) time.Time {
	if right.Before(left) {
		return right
	}

	return left
}
