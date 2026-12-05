package usage

import (
	"fmt"
	"time"
)

const (
	hour = time.Hour
	day  = 24 * time.Hour
)

// segment is a run of buckets of one resolution, [from, to) aligned to it.
type segment struct {
	res      Resolution
	from, to time.Time
}

// starts lists the first instants of the buckets of the segment.
func (s segment) starts() []time.Time {
	step := s.res.Step()
	out := make([]time.Time, 0, int(s.to.Sub(s.from)/step))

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

// finish sets partial: a bucket may have expired when the first (oldest) bucket of a segment has.
func (c *Client) finish(out plan, now time.Time) plan {
	for _, seg := range out.segments {
		if c.ret(seg.res).expired(seg.from.Add(seg.res.Step()), now) {
			out.partial = true
		}
	}

	return out
}

// planTotal chooses the buckets of a total. A period that is not aligned is rounded OUTWARD to whole hours (and to
// whole days when only daily buckets can answer); whole UTC days are read from daily buckets, the edges from hourly.
func (c *Client) planTotal(from, until, now time.Time) (plan, error) {
	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return plan{}, ErrInvalidPeriod
	}

	hourly := !c.hourly.off() && c.hourlyUsable(from, now)
	daily := !c.daily.off()

	switch {
	case hourly && daily:
		return c.finish(c.mixed(from, until), now), nil
	case hourly:
		return c.finish(c.single(Hourly, from, until, ResolutionHour), now), nil
	case daily:
		return c.finish(c.single(Daily, from, until, ResolutionDay), now), nil
	}

	return plan{}, ErrResolutionUnavailable
}

// hourlyUsable: with a known retention, hourly buckets answer the edges only when the first edge hour is not expired;
// otherwise the daily buckets answer (a wider period, honestly named).
func (c *Client) hourlyUsable(from, now time.Time) bool {
	if !c.hourly.known || c.daily.off() {
		return true
	}

	return !c.hourly.expired(from.Truncate(hour).Add(hour), now)
}

func (c *Client) single(res Resolution, from, to time.Time, name ResolutionName) plan {
	step := res.Step()
	start, end := from.Truncate(step), ceil(to, step)

	return plan{
		period: Period{From: start, To: end}, resolution: name, segments: []segment{{res: res, from: start, to: end}},
	}
}

// mixed reads whole days from daily buckets and the edges from hourly ones.
func (c *Client) mixed(from, to time.Time) plan {
	start, end := from.Truncate(hour), ceil(to, hour)
	firstDay, lastDay := ceil(start, day), end.Truncate(day)

	if !firstDay.Before(lastDay) {
		return c.single(Hourly, from, to, ResolutionHour)
	}

	out := plan{period: Period{From: start, To: end}, resolution: ResolutionMixed}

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

// planSeries chooses the buckets of a series: one bucket per point.
func (c *Client) planSeries(from, until, now time.Time, gran Granularity) (plan, error) {
	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return plan{}, ErrInvalidPeriod
	}

	switch gran {
	case Hour:
		if c.hourly.off() {
			return plan{}, ErrResolutionUnavailable
		}

		return c.finish(c.single(Hourly, from, until, ResolutionHour), now), nil
	case Day:
		if c.daily.off() {
			return plan{}, ErrResolutionUnavailable
		}

		return c.finish(c.single(Daily, from, until, ResolutionDay), now), nil
	}

	return plan{}, fmt.Errorf("%w: %d", ErrInvalidGranularity, int(gran))
}

// ceil rounds up to a multiple of step since the epoch (UTC).
func ceil(at time.Time, step time.Duration) time.Time {
	down := at.Truncate(step)
	if down.Equal(at) {
		return down
	}

	return down.Add(step)
}
