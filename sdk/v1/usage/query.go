package usage

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// group is the selectors of one flag set: the explicit keys (sorted, unique) and whether the whole set was asked.
type group struct {
	name  string
	keys  []string
	whole bool
}

// grouped is the validated selectors, grouped by flag set in the order of first appearance.
type grouped struct {
	byName map[string]*group
	sets   []*group
}

// counts is the buckets of every key of a flag set, by key, for one or more segments in time order.
type counts struct {
	byKey map[string][]Bucket
	keys  []string
}

// totals is the sum over the period of every key of a flag set, by key.
type totals struct {
	byKey map[string]int64
	keys  []string
}

// fetchKeys is what the store is asked for: nil (every key) when the whole set was asked.
func (g *group) fetchKeys() []string {
	if g.whole {
		return nil
	}

	return g.keys
}

// group validates the selectors and groups them by flag set.
func groupSelectors(sel []Selector) (grouped, error) {
	out := grouped{byName: map[string]*group{}}

	for _, one := range sel {
		var name, key string

		whole := false

		switch typed := one.(type) {
		case Flag:
			name, key = typed.FlagSet, typed.Key
			if key == "" {
				return grouped{}, ErrEmptyKey
			}
		case FlagSet:
			name, whole = typed.Name, true
		}

		if name == "" {
			return grouped{}, ErrEmptyFlagSet
		}

		held := out.byName[name]
		if held == nil {
			held = &group{name: name}
			out.byName[name] = held
			out.sets = append(out.sets, held)
		}

		held.whole = held.whole || whole
		if key != "" {
			held.keys = append(held.keys, key)
		}
	}

	for _, held := range out.sets {
		held.keys = slices.Compact(slices.Sorted(slices.Values(held.keys)))
	}

	return out, nil
}

// hasWhole reports that a selector names a whole flag set.
func (g grouped) hasWhole() bool {
	for _, held := range g.sets {
		if held.whole {
			return true
		}
	}

	return false
}

// check passes a cancelled context through before any store call.
func check(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("usage: %w", err)
	}

	return nil
}

func storeErr(err error) error { return fmt.Errorf("%w: %w", ErrStore, err) }

// fetch asks the store once per segment and merges the answers by key.
func (c *Client) fetch(ctx context.Context, held *group, segs []segment) (counts, error) {
	out := counts{byKey: map[string][]Bucket{}}

	for _, seg := range segs {
		got, err := c.store.Counts(ctx, held.name, seg.res, seg.from, seg.to, held.fetchKeys())
		if err != nil {
			return counts{}, storeErr(err)
		}

		for _, series := range got {
			out.byKey[series.Key] = append(out.byKey[series.Key], series.Buckets...)
		}
	}

	out.keys = slices.Sorted(maps.Keys(out.byKey))

	return out, nil
}

// fetchTotals asks the store for the buckets in batches of [CountsBatchBuckets] and adds each batch to the running sum
// of its keys before it asks for the next, so a total holds the buckets of one batch for each key and never the whole
// period (memory is O(keys), not O(keys x buckets)).
func (c *Client) fetchTotals(ctx context.Context, held *group, segs []segment) (totals, error) {
	out := totals{byKey: map[string]int64{}}

	for _, seg := range segs {
		span := CountsBatchBuckets * seg.res.Step()

		for from := seg.from; from.Before(seg.to); from = from.Add(span) {
			got, err := c.store.Counts(ctx, held.name, seg.res, from, minTime(from.Add(span), seg.to), held.fetchKeys())
			if err != nil {
				return totals{}, storeErr(err)
			}

			for _, series := range got {
				sum := out.byKey[series.Key] // present (even at zero) for a key that has a series
				for _, bucket := range series.Buckets {
					sum += bucket.Count
				}

				out.byKey[series.Key] = sum
			}
		}
	}

	out.keys = slices.Sorted(maps.Keys(out.byKey))

	return out, nil
}

// minTime is the earlier of two instants.
func minTime(left, right time.Time) time.Time {
	if right.Before(left) {
		return right
	}

	return left
}

// expand lists, for each selector in order, the keys it selects in a flag set.
func expand[T any](sel []Selector, byName map[string]T, keysOf func(T) []string) []Flag {
	var out []Flag

	for _, one := range sel {
		switch s := one.(type) {
		case Flag:
			out = append(out, s)
		case FlagSet:
			for _, key := range keysOf(byName[s.Name]) {
				out = append(out, Flag{FlagSet: s.Name, Key: key})
			}
		}
	}

	return out
}

// FlagsBetween is the count of each selected flag for [from, until): the window also says the effective period, which
// buckets answered and whether some may have expired. Buckets are hourly when the instant is inside the hourly
// retention and daily buckets answer the part the hourly ones cannot; the first bucket is counted whole, so the period
// is rounded outward. The relay's ops API answers from it.
//
// A call with no selector returns an empty result and makes no store call. Results follow the order of the selectors,
// one entry per selected flag (a [Flag] gives exactly one entry, zero count when there is no data; a [FlagSet] gives
// one entry per flag with usage data, sorted by key); duplicates give duplicates.
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrInvalidPeriod], [ErrResolutionUnavailable], [ErrStore],
// or the error of the context.
func (c *Client) FlagsBetween(ctx context.Context, from, until time.Time, sel ...Selector) (Window, error) {
	err := c.readyFor(ctx, len(sel))
	if err != nil {
		return Window{}, err
	}

	return c.between(ctx, from, until, c.nowUTC(), sel)
}

// between is [Client.FlagsBetween] at a clock reading.
func (c *Client) between(ctx context.Context, from, until, now time.Time, sel []Selector) (Window, error) {
	if len(sel) == 0 {
		return Window{Totals: []FlagTotal{}}, check(ctx)
	}

	groups, err := groupSelectors(sel)
	if err != nil {
		return Window{}, err
	}

	chosen, err := c.planTotal(from, until, now)
	if err != nil {
		return Window{}, err
	}

	err = check(ctx)
	if err != nil {
		return Window{}, err
	}

	byName := map[string]totals{}

	for _, held := range groups.sets {
		byName[held.name], err = c.fetchTotals(ctx, held, chosen.segments)
		if err != nil {
			return Window{}, err
		}
	}

	flags := expand(sel, byName, func(got totals) []string { return got.keys })
	out := Window{
		Totals: make([]FlagTotal, len(flags)), Period: chosen.period, Granularity: chosen.gran, Mixed: chosen.mixed,
		Partial: chosen.partial,
	}

	for i, flag := range flags {
		count := byName[flag.FlagSet].byKey[flag.Key]
		out.Totals[i] = FlagTotal{Flag: flag, Count: count, From: chosen.period.From, To: chosen.period.To}
	}

	return out, nil
}

// FlagsFrom is [Client.FlagsBetween] from the instant until now: the count of each selected flag.
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrInvalidPeriod] (from is not before now),
// [ErrResolutionUnavailable], [ErrStore], or the error of the context.
func (c *Client) FlagsFrom(ctx context.Context, from time.Time, sel ...Selector) ([]FlagTotal, error) {
	err := c.readyFor(ctx, len(sel))
	if err != nil {
		return nil, err
	}

	now := c.nowUTC()

	win, err := c.between(ctx, from, now, now, sel)

	return win.Totals, err
}

// Total is the count of one flag from the instant until now: [Client.FlagsFrom] for a single flag, without the slice.
// A flag with no usage data is a zero count, not an error; the period is rounded outward like that of FlagsFrom
// ([FlagTotal.From] says to what).
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrInvalidPeriod] (from is not before now),
// [ErrResolutionUnavailable], [ErrStore], or the error of the context.
func (c *Client) Total(ctx context.Context, from time.Time, flag Flag) (FlagTotal, error) {
	totals, err := c.FlagsFrom(ctx, from, flag)
	if err != nil {
		return FlagTotal{}, err
	}

	return totals[0], nil
}

// SeriesBetween is the zero-filled buckets of [from, until) at the granularity for each selected flag.
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrInvalidPeriod], [ErrInvalidGranularity],
// [ErrResolutionUnavailable], [ErrPeriodTooLarge], [ErrStore], or the error of the context.
func (c *Client) SeriesBetween(
	ctx context.Context, from, until time.Time, gran Granularity, sel ...Selector,
) (SeriesWindow, error) {
	err := c.readyFor(ctx, len(sel))
	if err != nil {
		return SeriesWindow{}, err
	}

	return c.series(ctx, from, until, c.nowUTC(), gran, sel)
}

// series is [Client.SeriesBetween] at a clock reading.
func (c *Client) series(
	ctx context.Context, from, until, now time.Time, gran Granularity, sel []Selector,
) (SeriesWindow, error) {
	if len(sel) == 0 {
		return SeriesWindow{Series: []FlagSeries{}, Granularity: gran}, check(ctx)
	}

	groups, err := groupSelectors(sel)
	if err != nil {
		return SeriesWindow{}, err
	}

	chosen, err := c.planSeries(from, until, now, gran, groups.hasWhole())
	if err != nil {
		return SeriesWindow{}, err
	}

	err = check(ctx)
	if err != nil {
		return SeriesWindow{}, err
	}

	byName := map[string]counts{}

	for _, held := range groups.sets {
		byName[held.name], err = c.fetch(ctx, held, chosen.segments)
		if err != nil {
			return SeriesWindow{}, err
		}
	}

	var starts []time.Time // a series has at most one segment
	if len(chosen.segments) > 0 {
		starts = chosen.segments[0].starts()
	}

	flags := expand(sel, byName, func(got counts) []string { return got.keys })
	out := SeriesWindow{
		Series: make([]FlagSeries, len(flags)), Period: chosen.period, Granularity: gran, Partial: chosen.partial,
	}

	for i, flag := range flags {
		got := byName[flag.FlagSet].byKey[flag.Key]
		buckets := make([]Bucket, len(starts))

		for n, start := range starts {
			buckets[n].Start = start
			if n < len(got) {
				buckets[n].Count = got[n].Count
			}
		}

		out.Series[i] = FlagSeries{Flag: flag, Buckets: buckets}
	}

	return out, nil
}

// FlagsHourly is every hourly bucket that the retention keeps, up to the current hour.
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrResolutionUnavailable], [ErrStore], or the error of the
// context.
func (c *Client) FlagsHourly(ctx context.Context, sel ...Selector) ([]FlagSeries, error) {
	err := c.readyFor(ctx, len(sel))
	if err != nil {
		return nil, err
	}

	return c.retained(ctx, Hour, c.current().hourly, DefaultHourlyRetention, sel)
}

// FlagsDaily is every daily bucket that the retention keeps, up to the current day.
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrResolutionUnavailable], [ErrStore], or the error of the
// context.
func (c *Client) FlagsDaily(ctx context.Context, sel ...Selector) ([]FlagSeries, error) {
	err := c.readyFor(ctx, len(sel))
	if err != nil {
		return nil, err
	}

	return c.retained(ctx, Day, c.current().daily, DefaultDailyRetention, sel)
}

func (c *Client) retained(
	ctx context.Context, gran Granularity, told retention, fallback time.Duration, sel []Selector,
) ([]FlagSeries, error) {
	keep := fallback
	if told.known {
		keep = told.d
	}

	now := c.nowUTC()

	win, err := c.series(ctx, now.Add(-keep), now.Add(time.Nanosecond), now, gran, sel)

	return win.Series, err
}

// LastUsed is the last use of each selected flag.
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrStore], or the error of the context.
func (c *Client) LastUsed(ctx context.Context, sel ...Selector) ([]FlagLastUsed, error) {
	notReady := c.readyFor(ctx, len(sel))
	if notReady != nil {
		return nil, notReady
	}

	return c.lastUsedOf(ctx, sel)
}

// lastUsedOf is [Client.LastUsed] for a client that is ready.
func (c *Client) lastUsedOf(ctx context.Context, sel []Selector) ([]FlagLastUsed, error) {
	if len(sel) == 0 {
		return []FlagLastUsed{}, check(ctx)
	}

	groups, err := groupSelectors(sel)
	if err != nil {
		return nil, err
	}

	err = check(ctx)
	if err != nil {
		return nil, err
	}

	type seenSet struct {
		byKey map[string]KeyLastUsed
		keys  []string
	}

	byName := map[string]seenSet{}
	whole := map[string]counts{}

	for _, held := range groups.sets {
		got, lastErr := c.store.LastUsed(ctx, held.name, held.fetchKeys())
		if lastErr != nil {
			return nil, storeErr(lastErr)
		}

		set := seenSet{byKey: map[string]KeyLastUsed{}}
		for _, entry := range got {
			set.byKey[entry.Key] = entry
			set.keys = append(set.keys, entry.Key)
		}

		slices.Sort(set.keys)

		byName[held.name] = set
		whole[held.name] = counts{keys: set.keys}
	}

	flags := expand(sel, whole, func(got counts) []string { return got.keys })
	out := make([]FlagLastUsed, len(flags))

	for i, flag := range flags {
		entry := byName[flag.FlagSet].byKey[flag.Key]
		out[i] = FlagLastUsed{Flag: flag, At: entry.At.UTC(), Seen: entry.Seen}
	}

	return out, nil
}

// UnusedSince lists the flags of the set last used before the instant, oldest first (then by key), one page at a
// time: pass [FlagPage.Next] as [Page.Cursor] for the next page; a page is stable under writes between calls. Last
// uses have whole-second precision. Only flags used at least once and not yet pruned by the writer can be listed: see
// [Client.NeverUsed].
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrInvalidPage], [ErrStore], or the error of the context ([ErrScanMoved]
// is wrapped in [ErrStore]).
func (c *Client) UnusedSince(ctx context.Context, flagSet FlagSet, since time.Time, page Page) (FlagPage, error) {
	err := c.ready(ctx)
	if err != nil {
		return FlagPage{}, err
	}

	if flagSet.Name == "" {
		return FlagPage{}, ErrEmptyFlagSet
	}

	if page.Limit < 0 {
		return FlagPage{}, ErrInvalidPage
	}

	err = check(ctx)
	if err != nil {
		return FlagPage{}, err
	}

	got, err := c.store.Scan(ctx, flagSet.Name, since.UTC(), page)
	if err != nil {
		if errors.Is(err, ErrInvalidPage) {
			return FlagPage{}, fmt.Errorf("usage: unused since: %w", err)
		}

		return FlagPage{}, storeErr(err)
	}

	horizon, err := c.horizonOf(ctx) // the client is ready: the note is not read a second time
	if err != nil {
		return FlagPage{}, err
	}

	out := FlagPage{Flags: make([]FlagLastUsed, len(got.Keys)), Next: got.Next, Horizon: horizon}

	for i, entry := range got.Keys {
		out.Flags[i] = FlagLastUsed{Flag: Flag{FlagSet: flagSet.Name, Key: entry.Key}, At: entry.At.UTC(), Seen: true}
	}

	return out, nil
}

// NeverUsed returns those of the known flags that the store has no last use for, in the order given: "never" means
// "not since [Client.Horizon]".
//
// Errors: [ErrNilStore], [ErrEmptyFlagSet], [ErrEmptyKey], [ErrStore], or the error of the context.
func (c *Client) NeverUsed(ctx context.Context, known ...Flag) ([]Flag, error) {
	err := c.readyFor(ctx, len(known))
	if err != nil {
		return nil, err
	}

	sel := make([]Selector, len(known))
	for i, flag := range known {
		sel[i] = flag
	}

	seen, err := c.lastUsedOf(ctx, sel)
	if err != nil {
		return nil, err
	}

	never := []Flag{}

	for _, entry := range seen {
		if !entry.Seen {
			never = append(never, entry.Flag)
		}
	}

	return never, nil
}

// Horizon is the oldest instant that the last-use data can still tell about: a flag that is absent from
// [Client.NeverUsed] answers, or from [Client.UnusedSince] pages, was not used since the horizon at most, and anything
// older is unknown. The zero time means "unknown": the writer never prunes, or the client was not told that it does
// (see [WithLastUsedRetention]).
//
// Errors: [ErrNilStore] or the error of the context; it asks the store nothing.
func (c *Client) Horizon(ctx context.Context) (time.Time, error) {
	err := c.ready(ctx)
	if err != nil {
		return time.Time{}, err
	}

	return c.horizonOf(ctx)
}

// horizonOf is [Client.Horizon] for a client that is ready.
func (c *Client) horizonOf(ctx context.Context) (time.Time, error) {
	err := check(ctx)
	if err != nil {
		return time.Time{}, err
	}

	lastUsed := c.current().lastUsed // one read: the learned set may be published meanwhile
	if !lastUsed.known || lastUsed.d <= 0 {
		return time.Time{}, nil // unknown, or the writer never prunes
	}

	return c.nowUTC().Add(-lastUsed.d), nil
}
