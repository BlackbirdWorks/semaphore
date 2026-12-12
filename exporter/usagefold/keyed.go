package usagefold

import (
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
)

// KeyedBucket is a bucket with the key of its hash in the key layout.
type KeyedBucket struct {
	Bucket

	// Key is the key of the hash that holds the counts.
	Key string
}

// KeyedBuckets are the hourly and daily buckets of the flag set under their keys of the layout, in bytewise order of
// the key. It is what the exporters of a store that keeps one hash for each bucket write, so that they all agree on
// the keys that the reader of the layout reads. A nil set has none.
func (s *Set) KeyedBuckets(keys layout.Layout, flagSet string) []KeyedBucket {
	if s == nil {
		return nil
	}

	byKey := map[string]Bucket{}

	for _, held := range s.Hours {
		byKey[keys.HourBucket(flagSet, held.Start).Key] = held
	}

	for _, held := range s.Days {
		byKey[keys.DayBucket(flagSet, held.Start).Key] = held
	}

	out := make([]KeyedBucket, 0, len(byKey))
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		out = append(out, KeyedBucket{Bucket: byKey[key], Key: key})
	}

	return out
}

// Cutoff is the score below which a last use is pruned at the instant now: the last use of a flag that is older than
// the retention. It is meaningful only for a retention above zero.
func Cutoff(now time.Time, retention time.Duration) int64 { return now.Add(-retention).Unix() }
