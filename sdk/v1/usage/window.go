package usage

// Window is the answer of [Reader.FlagsBetween].
type Window struct {
	// Period is the effective period: the asked one rounded outward to whole hours (or days).
	Period Period
	// Totals has one entry per selected flag, in the order of the selectors.
	Totals []FlagTotal
	// Granularity is the size of the finest buckets that answered: [Hour] unless every bucket was daily.
	Granularity Granularity
	// Partial is true when the retention told to the client says that a bucket of the period may have expired, so a
	// count can be too low. It is never true when no retention was told.
	Partial bool
	// Mixed is true when whole days came from daily buckets and the edges from hourly ones: Granularity is [Hour]
	// then.
	Mixed bool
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
