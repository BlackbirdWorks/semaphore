package usage

import (
	"fmt"
	"slices"
	"time"
)

const (
	hour = time.Hour
	day  = 24 * time.Hour
)

// Bounds of one call. A period is clamped to what the store can hold, so a request for year 1 is answered for the
// retained span and says so through Partial and Period.
const (
	// MaxBuckets is the most buckets of one granularity that a call reads for one flag: the period is clamped to
	// the last MaxBuckets buckets (about 416 days of hourly buckets).
	MaxBuckets = 10000
	// MaxWholeSetBuckets is the most buckets of a series that a [FlagSet] selector may ask for (31 days of hourly
	// buckets): a whole set reads every field of every bucket, so a longer series must name its flags with [Flag].
	MaxWholeSetBuckets = 744
	// CountsBatchBuckets is the most buckets that a total asks the store for in one call: the client adds each batch
	// to the running sums before it asks for the next, so the memory of a total of a whole flag set is O(keys), not
	// O(keys x buckets).
	CountsBatchBuckets = 64
)

// segment is a run of buckets of one granularity, [from, to) aligned to it.
type segment struct {
	from, to time.Time
	res      Granularity
}

// plan is the buckets that answer a window.
type plan struct {
	period   Period
	segments []segment
	gran     Granularity
	partial  bool
	mixed    bool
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

// ret is the told retention of a granularity.
func (set retentionSet) ret(res Granularity) retention {
	if res == Day {
		return set.daily
	}

	return set.hourly
}

// keep is the span that bounds a lookback of a granularity: the told retention, else the longest span of
// [MaxBuckets] buckets. A client that was told nothing reads what the store has and clamps only to [MaxBuckets].
func (set retentionSet) keep(res Granularity) time.Duration {
	told := set.ret(res)
	if told.known {
		return told.d
	}

	return MaxBuckets * res.Step()
}

// bound clamps a period to what can exist for buckets of the granularity: not after now, not before the told
// retention (and never more than [MaxBuckets] buckets). It reports whether the start was moved.
func (set retentionSet) bound(from, until, now time.Time, res Granularity) (time.Time, time.Time, bool) {
	step := res.Step()

	if open := now.Add(time.Hour).Truncate(time.Hour); until.After(open) {
		until = open // the end of the hour that holds now
	}

	lower := now.Add(-min(set.keep(res), MaxBuckets*step)).Truncate(step)
	clamped := from.Before(lower)

	if clamped {
		from = lower
	}

	return from, until, clamped
}

// empty is the plan of a period with nothing left after clamping.
func empty(at time.Time, gran Granularity) *plan {
	at = at.Truncate(time.Hour)

	return &plan{period: Period{From: at, To: at}, gran: gran, partial: true}
}

// finish sets partial: a bucket may have expired when the first (oldest) bucket of a segment has.
func (set retentionSet) finish(out *plan, now time.Time) *plan {
	for _, seg := range out.segments {
		if set.ret(seg.res).expired(seg.from.Add(seg.res.Step()), now) {
			out.partial = true
		}
	}

	return out
}

// widest is the granularity whose retention reaches furthest back among those that are on: a period is cut to what
// the longer of the two retentions can still hold, and the plan then reads each part from the resolution that has it.
func (set retentionSet) widest() Granularity {
	if !set.daily.off() && (set.hourly.off() || set.keep(Day) > set.keep(Hour)) {
		return Day
	}

	return Hour
}

// hourlyWhereDailyExpired turns the days of a daily segment whose daily buckets are known to be gone into hourly
// segments: with a daily retention shorter than the hourly one, the hourly buckets still hold them.
func (set retentionSet) hourlyWhereDailyExpired(out *plan, now time.Time) *plan {
	if !set.daily.known || set.hourly.off() {
		return out
	}

	var segs []segment

	for _, seg := range out.segments {
		if seg.res != Day {
			segs = appendSegment(segs, seg)

			continue
		}

		cut := seg.from
		for cut.Before(seg.to) && set.daily.expired(cut.Add(day), now) {
			cut = cut.Add(day)
		}

		if cut.After(seg.from) {
			segs = appendSegment(segs, segment{res: Hour, from: seg.from, to: cut})
		}

		if cut.Before(seg.to) {
			segs = appendSegment(segs, segment{res: Day, from: cut, to: seg.to})
		}
	}

	out.segments = segs
	out.mixed = len(segs) > 1 && slices.ContainsFunc(segs, func(s segment) bool { return s.res == Day })

	if !out.mixed {
		out.gran = segs[0].res
	}

	return out
}

// appendSegment adds a segment, joining it to a contiguous one of the same resolution before it.
func appendSegment(segs []segment, seg segment) []segment {
	if n := len(segs); n > 0 && segs[n-1].res == seg.res && segs[n-1].to.Equal(seg.from) {
		segs[n-1].to = seg.to

		return segs
	}

	return append(segs, seg)
}

// planTotal chooses the buckets of a total. A period that is not aligned is rounded OUTWARD to whole hours (and to
// whole days when only daily buckets can answer); whole UTC days are read from daily buckets, the edges from hourly.
func (c *Client) planTotal(from, until, now time.Time) (*plan, error) {
	set := c.current() // one snapshot for the whole plan: the learned set may be published meanwhile

	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return nil, ErrInvalidPeriod
	}

	if set.hourly.off() && set.daily.off() {
		return nil, ErrResolutionUnavailable
	}

	res := set.widest()

	from, until, clamped := set.bound(from, until, now, res)
	if !from.Before(until) {
		return empty(earlier(from, until), res), nil
	}

	// the resolution is chosen for the clamped start: the first hour that can still exist is what hourlyUsable asks about
	hourly := !set.hourly.off() && set.hourlyUsable(from, now)
	daily := !set.daily.off()

	out := set.planBounded(from, until, now, hourly, daily)
	out.partial = out.partial || clamped

	return out, nil
}

func (set retentionSet) planBounded(from, until, now time.Time, hourly, daily bool) *plan {
	switch {
	case hourly && daily:
		return set.finish(set.hourlyWhereDailyExpired(mixed(from, until), now), now)
	case hourly:
		return set.finish(single(Hour, from, until), now)
	}

	return set.finish(single(Day, from, until), now)
}

// hourlyUsable: with a known retention, hourly buckets answer the edges only when the first edge hour is not expired;
// otherwise the daily buckets answer (a wider period, honestly named).
func (set retentionSet) hourlyUsable(from, now time.Time) bool {
	if !set.hourly.known || set.daily.off() {
		return true
	}

	return !set.hourly.expired(from.Truncate(hour).Add(hour), now)
}

func single(res Granularity, from, to time.Time) *plan {
	step := res.Step()
	start, end := from.Truncate(step), ceil(to, step)

	return &plan{
		period: Period{From: start, To: end}, gran: res, segments: []segment{{res: res, from: start, to: end}},
	}
}

// mixed reads whole days from daily buckets and the edges from hourly ones.
func mixed(from, to time.Time) *plan {
	start, end := from.Truncate(hour), ceil(to, hour)
	firstDay, lastDay := ceil(start, day), end.Truncate(day)

	if !firstDay.Before(lastDay) {
		return single(Hour, from, to)
	}

	out := &plan{period: Period{From: start, To: end}, gran: Hour, mixed: true}

	if start.Before(firstDay) {
		out.segments = append(out.segments, segment{res: Hour, from: start, to: firstDay})
	}

	out.segments = append(out.segments, segment{res: Day, from: firstDay, to: lastDay})

	if lastDay.Before(end) {
		out.segments = append(out.segments, segment{res: Hour, from: lastDay, to: end})
	}

	if len(out.segments) == 1 {
		out.gran, out.mixed = Day, false
	}

	return out
}

// planSeries chooses the buckets of a series: one bucket per point. A whole-set selector limits the series to
// [MaxWholeSetBuckets].
func (c *Client) planSeries(from, until, now time.Time, gran Granularity, whole bool) (*plan, error) {
	set := c.current() // one snapshot for the whole plan: the learned set may be published meanwhile

	from, until = from.UTC(), until.UTC()
	if !from.Before(until) {
		return nil, ErrInvalidPeriod
	}

	res, off := Hour, set.hourly.off()

	switch gran {
	case Hour:
	case Day:
		res, off = Day, set.daily.off()
	default:
		return nil, fmt.Errorf("%w: %d", ErrInvalidGranularity, int(gran))
	}

	if off {
		return nil, ErrResolutionUnavailable
	}

	from, until, clamped := set.bound(from, until, now, res)
	if !from.Before(until) {
		return empty(earlier(from, until), res), nil
	}

	out := set.finish(single(res, from, until), now)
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
