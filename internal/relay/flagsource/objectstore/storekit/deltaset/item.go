package deltaset

import (
	"bytes"
	"encoding/json/jsontext"
	"maps"
)

// Item is one item of a store as an adapter reads it.
type Item struct {
	// Key is the item key (the flag name).
	Key string
	// Definition is the JSON of the flag definition, as the adapter assembles a flag file from it. The set copies it
	// on the way in and [Set.Live] copies it on the way out. Empty for a tombstone.
	Definition jsontext.Value
	// Updated is the update time the writer set, in UTC milliseconds since the epoch. A value of zero or less means
	// the item has none.
	Updated int64
	// Rev is the optional revision of the writer, the tie-break of one update time.
	Rev int64
	// Deleted marks a tombstone.
	Deleted bool
	// Unreadable marks an item the adapter found but could not read (its definition is in a form the adapter cannot
	// turn into JSON). The set does not apply it: a delta leaves what it holds for the key as it is, a full read keeps
	// the held item for the key (and has none for it when none is held), and it does not count as a missing item or
	// change the version of the key. It moves the sync mark like a readable item (not when its update time is in the
	// future), so that the next delta does not reach back to it for ever. Only Key and Updated are read.
	Unreadable bool
}

// bound is the latest update time that is not in the future: the store time plus the overlap, when the adapter
// supplied the store time.
type bound struct {
	at    int64
	known bool
}

type merged struct {
	next        map[string]Item
	applied     int
	tombstones  int
	liveChanged bool
}

type tally struct {
	live          int
	withoutUpdate int
	tombstones    int
}

func (i Item) clone() Item {
	i.Definition = jsontext.Value(bytes.Clone(i.Definition))

	return i
}

// beats tells whether i replaces the held item cur. The greater update time wins, then the greater revision. At one
// version a tombstone wins over a live item, and a live item with other bytes replaces a live item (a writer that
// reuses a version); the same bytes are no change.
func (i Item) beats(cur Item) bool {
	switch {
	case i.Updated != cur.Updated || i.Rev != cur.Rev:
		return i.newerThan(cur.Updated, cur.Rev)
	case i.Deleted != cur.Deleted:
		return i.Deleted
	default:
		return !i.Deleted && !bytes.Equal(i.Definition, cur.Definition)
	}
}

// newerThan tells whether the version of i (the update time, then the revision) is higher than the given one: the one
// version order of every item, in the apply rule and in the memory of removed items.
func (i Item) newerThan(updated, rev int64) bool {
	return i.Updated > updated || i.Updated == updated && i.Rev > rev
}

// future tells whether an update time is past the bound. Nothing is in the future while the store time is unknown.
func (b bound) future(updated int64) bool { return b.known && updated > b.at }

// replaces tells whether i replaces the held item cur in a delta: it beats it, or the held item has a future version
// (a writer error) and i has none, so that a writer's correction is not refused by the bad time it corrects.
func (i Item) replaces(cur Item, limit bound) bool {
	return i.beats(cur) || limit.future(cur.Updated) && !limit.future(i.Updated)
}

// same tells whether two items are the same in every field that matters to the held state.
func (i Item) same(o Item) bool {
	return i.Updated == o.Updated && i.Rev == o.Rev && i.Deleted == o.Deleted && bytes.Equal(i.Definition, o.Definition)
}

// liveChange tells whether replacing cur (held when ok) by change alters what [Set.Live] returns.
func liveChange(cur Item, ok bool, change Item) bool {
	was := ok && !cur.Deleted

	switch {
	case was != !change.Deleted:
		return true
	case was:
		return !bytes.Equal(cur.Definition, change.Definition)
	default:
		return false
	}
}

// merge applies items to a copy of held with the apply rule.
func merge(held map[string]Item, items []Item, limit bound) merged {
	out := merged{next: maps.Clone(held)}
	if out.next == nil {
		out.next = make(map[string]Item, len(items))
	}

	for _, change := range items {
		cur, ok := out.next[change.Key]
		if ok && !change.replaces(cur, limit) {
			continue
		}

		out.next[change.Key] = change.clone()
		out.applied++

		if change.Deleted {
			out.tombstones++
		}

		if liveChange(cur, ok, change) {
			out.liveChanged = true
		}
	}

	return out
}

func count(items map[string]Item) tally {
	var out tally

	for _, held := range items {
		switch {
		case held.Deleted:
			out.tombstones++
		case held.Updated <= 0:
			out.live++
			out.withoutUpdate++
		default:
			out.live++
		}
	}

	return out
}
