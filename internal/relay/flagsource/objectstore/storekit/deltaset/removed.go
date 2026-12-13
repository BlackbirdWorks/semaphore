package deltaset

import "time"

// RemovedCap is the most removed keys a [Set] remembers; when a mass delete passes it the oldest are forgotten first.
const RemovedCap = 10_000

// removal is what the set remembers of a live item it removed: the version it held, and when it removed it.
type removal struct {
	at      time.Duration
	updated int64
	rev     int64
	seq     uint64
}

// removedRef is one place of a key in the order of removal; it is stale when the entry of the key has a newer seq.
type removedRef struct {
	key string
	seq uint64
}

// removedLog is the removed items of a [Set] in [CountMode], where a delete leaves no tombstone: the version each held
// when the relay removed it, so that a read from a node that lags (a replica that still holds the item) cannot bring it
// back at that version or a lower one. It is bounded by [RemovedCap] and by the stale grace.
type removedLog struct {
	entries map[string]removal
	order   []removedRef
	seq     uint64
}

func (l *removedLog) reset() {
	l.entries, l.order = nil, nil
}

// expire forgets the entries older than the grace, oldest first.
func (l *removedLog) expire(now, grace time.Duration) {
	for len(l.order) > 0 {
		ref := l.order[0]

		cur, ok := l.entries[ref.key]
		if ok && cur.seq == ref.seq && now-cur.at < grace {
			return
		}

		if ok && cur.seq == ref.seq {
			delete(l.entries, ref.key)
		}

		l.order = l.order[1:]
	}
}

// note remembers that the item was removed at now, and forgets the oldest entries past the cap.
func (l *removedLog) note(held Item, now time.Duration) {
	if l.entries == nil {
		l.entries = map[string]removal{}
	}

	l.seq++
	l.entries[held.Key] = removal{at: now, updated: held.Updated, rev: held.Rev, seq: l.seq}
	l.order = append(l.order, removedRef{key: held.Key, seq: l.seq})

	for len(l.entries) > RemovedCap && len(l.order) > 0 {
		ref := l.order[0]
		if cur, ok := l.entries[ref.key]; ok && cur.seq == ref.seq {
			delete(l.entries, ref.key)
		}

		l.order = l.order[1:]
	}
}

// screen splits the items of a read into those that may be applied and the number of stale copies: live items at a
// version equal or lower than the one the set held when it removed the key. It changes nothing; the keys of the items
// that are newer than a removal are returned so that the caller forgets them when it commits.
func (l *removedLog) screen(items []Item, now, grace time.Duration) ([]Item, int, []string) {
	if len(l.entries) == 0 {
		return items, 0, nil
	}

	var (
		kept      []Item
		recreated []string
		stale     int
	)

	for i, item := range items {
		cur, ok := l.entries[item.Key]
		if !ok || item.Deleted || now-cur.at >= grace {
			if kept != nil {
				kept = append(kept, item)
			}

			continue
		}

		if item.Updated > cur.updated || item.Updated == cur.updated && item.Rev > cur.rev {
			recreated = append(recreated, item.Key)

			if kept != nil {
				kept = append(kept, item)
			}

			continue
		}

		if kept == nil {
			kept = append(make([]Item, 0, len(items)), items[:i]...)
		}

		stale++
	}

	if kept == nil {
		return items, stale, recreated
	}

	return kept, stale, recreated
}

func (l *removedLog) forget(keys []string) {
	for _, key := range keys {
		delete(l.entries, key)
	}
}
