package deltaset

import (
	"maps"
	"time"
)

// Item is one item of a store as an adapter reads it.
type Item struct {
	// Key is the item key (the flag name).
	Key string
	// Definition is the JSON of the flag definition, as the adapter assembles a flag file from it. The set keeps the
	// slice: the caller must not change it afterwards. Empty for a tombstone.
	Definition []byte
	// Updated is the update time the writer set, in UTC milliseconds since the epoch; 0 when the item has none.
	Updated int64
	// Rev is the optional revision of the writer, the tie-break of one update time.
	Rev int64
	// Deleted marks a tombstone.
	Deleted bool
}

// newer tells that the version of i is greater than the one of o.
func (i Item) newer(o Item) bool {
	if i.Updated != o.Updated {
		return i.Updated > o.Updated
	}

	return i.Rev > o.Rev
}

// merge applies items to a copy of held with the apply rule and reports the items that changed the copy.
func merge(held map[string]Item, items []Item) (map[string]Item, int, int) {
	next := maps.Clone(held)
	if next == nil {
		next = make(map[string]Item, len(items))
	}

	applied, tombstones := 0, 0

	for _, change := range items {
		cur, ok := next[change.Key]
		if ok && !change.newer(cur) {
			continue
		}

		next[change.Key] = change

		applied++

		if change.Deleted {
			tombstones++
		}
	}

	return next, applied, tombstones
}

func liveCount(items map[string]Item) int {
	total := 0

	for _, held := range items {
		if !held.Deleted {
			total++
		}
	}

	return total
}

// ExpectedCount is the number of live items that a store holds when the held items are right and the delta is all that
// changed: the live count of the held items after the apply rule took the delta. A new live key adds one, a tombstone
// of a held live key removes one, an update or a re-creation of a held key adds none, and a delta item older than the
// held one changes nothing. A hard delete is invisible to it, which is the point: the store count then differs.
func ExpectedCount(held map[string]Item, delta []Item) int {
	next, _, _ := merge(held, delta)

	return liveCount(next)
}

// modified is the high water mark as a UTC time, zero when no item with an update time was seen.
func modified(highWater int64) time.Time {
	if highWater <= 0 {
		return time.Time{}
	}

	return time.UnixMilli(highWater).UTC()
}
