package usage

import "time"

// FlagTotal is the count of a flag over [From, To): the effective period, rounded outward to whole buckets.
type FlagTotal struct {
	From, To time.Time
	Flag     Flag
	Count    int64
}

// FlagSeries is the buckets of a flag in time order, zero-filled.
type FlagSeries struct {
	Flag    Flag
	Buckets []Bucket
}

// FlagLastUsed is the last use of a flag; Seen is false (and At zero) for a flag the store has no last use for.
type FlagLastUsed struct {
	At   time.Time
	Flag Flag
	Seen bool
}

// FlagPage is a page of flags last used before an instant, oldest first. Next is the offset of the following page and
// is meaningful only when More is true.
type FlagPage struct {
	// Horizon is [Reader.Horizon]: flags last used before it may be missing from the list.
	Horizon time.Time
	Flags   []FlagLastUsed
	Next    int
	More    bool
}

// Period is a span of UTC time, From included and To excluded.
type Period struct {
	From, To time.Time
}
