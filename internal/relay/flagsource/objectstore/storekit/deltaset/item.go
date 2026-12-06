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
	case i.Updated != cur.Updated:
		return i.Updated > cur.Updated
	case i.Rev != cur.Rev:
		return i.Rev > cur.Rev
	case i.Deleted != cur.Deleted:
		return i.Deleted
	default:
		return !i.Deleted && !bytes.Equal(i.Definition, cur.Definition)
	}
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

type merged struct {
	next        map[string]Item
	applied     int
	tombstones  int
	liveChanged bool
}

// merge applies items to a copy of held with the apply rule.
func merge(held map[string]Item, items []Item) merged {
	out := merged{next: maps.Clone(held)}
	if out.next == nil {
		out.next = make(map[string]Item, len(items))
	}

	for _, change := range items {
		cur, ok := out.next[change.Key]
		if ok && !change.beats(cur) {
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

type tally struct {
	live          int
	withoutUpdate int
	tombstones    int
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
