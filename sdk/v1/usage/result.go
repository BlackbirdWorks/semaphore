package usage

import (
	"time"
)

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

// FlagPage is a page of flags last used before an instant, oldest first (then by key). Next is the cursor of the
// following page, empty when this is the last one.
type FlagPage struct {
	// Horizon is [Client.Horizon]: flags last used before it may be missing from the list.
	Horizon time.Time
	Next    string
	Flags   []FlagLastUsed
}

// Period is a span of UTC time, From included and To excluded.
type Period struct {
	From, To time.Time
}
