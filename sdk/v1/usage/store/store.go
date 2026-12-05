// Package store is the port that a usage store adapter implements and the data types that cross it. It holds no
// query logic: an adapter fetches, the usage client decides. Package usage re-exports every name with a type alias, so
// a caller imports only package usage.
package store

import (
	"context"
	"time"
)

// Resolution is the size of the buckets of a [Store.Counts] call.
type Resolution int

// The resolutions.
const (
	// Hourly buckets cover one UTC hour.
	Hourly Resolution = iota + 1
	// Daily buckets cover one UTC day.
	Daily
)

// dayStep is the length of a daily bucket.
const dayStep = 24 * time.Hour

// Step is the length of one bucket.
func (r Resolution) Step() time.Duration {
	if r == Daily {
		return dayStep
	}

	return time.Hour
}

// Bucket is the count of one bucket.
type Bucket struct {
	// Start is the first instant of the bucket (UTC).
	Start time.Time
	// Count is the count of the bucket; zero when the bucket has no use or is gone.
	Count int64
}

// KeySeries is the buckets of one flag key.
type KeySeries struct {
	Key string
	// Buckets holds one entry per bucket of the asked range, in time order, zero-filled.
	Buckets []Bucket
}

// KeyLastUsed is the last use of one flag key.
type KeyLastUsed struct {
	// At is the last use (UTC); zero when Seen is false.
	At  time.Time
	Key string
	// Seen is false for a key the store has no last use for.
	Seen bool
}

// Page selects a window of a list: Limit entries from Offset. Limit zero means the store's default.
type Page struct {
	Offset, Limit int
}

// KeyPage is a page of flags last used before an instant, oldest use first (then by key).
type KeyPage struct {
	Keys []KeyLastUsed
	// Next is the offset of the following page; meaningful only when More is true.
	Next int
	// More is true when the list goes on after this page.
	More bool
}

// Store is the port of a usage store. Every method is read-only, safe for concurrent use and gets the flag set name
// as the caller wrote it (an adapter escapes it as its layout needs). The caller never passes duplicate keys.
type Store interface {
	// Counts returns the buckets of the resolution that cover [from, to); from and to are aligned to the resolution.
	// With keys, the result holds one entry per key, in the order of keys, zero-filled. With no keys, it holds every
	// key that has a count in any bucket of the range, sorted by key.
	Counts(ctx context.Context, flagSet string, res Resolution, from, to time.Time, keys []string) ([]KeySeries, error)
	// LastUsed returns the last use of the keys, one entry per key in the order of keys (Seen false when unknown).
	// With no keys it returns every key with a last use, sorted by key.
	LastUsed(ctx context.Context, flagSet string, keys []string) ([]KeyLastUsed, error)
	// Scan returns flags last used before the instant, oldest first, then by key, as one page.
	Scan(ctx context.Context, flagSet string, before time.Time, page Page) (KeyPage, error)
}
