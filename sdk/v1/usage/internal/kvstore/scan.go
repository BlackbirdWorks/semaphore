package kvstore

import (
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// maxScanAttempts is how often one page takes a fresh rank when a concurrent write moves the ranks between the two
// round trips of a page.
const maxScanAttempts = 3

// halves is the divisor of a binary search.
const halves = 2

// cursorPos is the place a cursor names: the last entry of the previous page.
type cursorPos struct {
	key string
	at  int64
}

// before reports that the member is not after the cursor in the order of the sorted set (score, then member bytes).
func (c cursorPos) before(score int64, member string) bool {
	return score < c.at || (score == c.at && member <= c.key)
}

// after reports that the member sorts after the cursor.
func (c cursorPos) after(score int64, member string) bool { return !c.before(score, member) }

// Scan implements [store.Store]. The cursor names the last entry of the previous page by (score, member): the next
// page holds the entries that sort after it in the order of the sorted set (score, then member bytes), so a write
// between two pages moves no other entry.
//
// Cost: the first page is one ZRANGEBYSCORE with a LIMIT. A later page finds the rank of the cursor (ZRANK when the
// member still has its score, else a binary search of its place among the members that share the score, about
// log2(ties) one-member reads) and reads limit+1 members by rank in one command that also carries the entry of the
// rank before as a guard, so a page ships O(limit) members however many flags share one second. A page is exact or
// the call fails with [store.ErrScanMoved].
func (r *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	ctx, cancel := r.bound(ctx)
	defer cancel()

	limit, err := page.Size()
	if err != nil {
		return store.KeyPage{}, r.wrap("scan", err)
	}

	lastKey := r.layout.LastKey(flagSet)
	endSec := before.UTC().Unix() // exclusive: a use at whole second S is listed when S < endSec

	var entries []store.KeyLastUsed

	if page.Cursor == "" {
		entries, err = r.firstEntries(ctx, lastKey, endSec, limit+1)
	} else {
		entries, err = r.entriesAfter(ctx, flagSet, lastKey, page.Cursor, endSec, limit+1)
	}

	if err != nil {
		return store.KeyPage{}, r.wrap("scan", err)
	}

	out := store.KeyPage{}

	// one more than the page tells whether a next page exists
	if len(entries) > limit {
		entries = entries[:limit]
		last := entries[limit-1]
		out.Next = store.EncodeCursor(flagSet, last.At.Unix(), last.Key)
	}

	out.Keys = entries

	return out, nil
}

// firstEntries reads the oldest entries below end.
func (r *Store) firstEntries(ctx context.Context, lastKey string, end int64, want int) ([]store.KeyLastUsed, error) {
	members, err := r.cmds.ZRangeByScore(ctx, lastKey, end, want)
	if err != nil {
		return nil, fmt.Errorf("read first entries: %w", err)
	}

	return toEntries(members), nil
}

func toEntries(members []Member) []store.KeyLastUsed {
	out := make([]store.KeyLastUsed, len(members))
	for i, entry := range members {
		out[i] = store.KeyLastUsed{Key: entry.Name, At: time.Unix(entry.Score, 0).UTC(), Seen: true}
	}

	return out
}

// entriesAfter reads up to want entries that sort after the cursor and below end. It takes the rank of the first entry
// after the cursor, then reads by rank in ONE command that starts one rank earlier. The answer is used only when it
// proves its own position: the entry at the rank before does not sort after the cursor and the entry at the rank sorts
// after it. Two neighbours in one answer of one command are one state of the set, so the entries read are exactly the
// entries after the cursor, whatever was written since the rank was taken. Any other answer means that a write moved
// the ranks: the rank is taken again, and after [maxScanAttempts] failures the scan fails with [store.ErrScanMoved]
// instead of returning a page that may skip or repeat an entry.
func (r *Store) entriesAfter(
	ctx context.Context, flagSet, lastKey, cursor string, end int64, want int,
) ([]store.KeyLastUsed, error) {
	second, member, err := store.ParseCursor(flagSet, cursor)
	if err != nil {
		return nil, fmt.Errorf("parse cursor: %w", err)
	}

	if second >= end {
		return nil, nil
	}

	from := cursorPos{at: second, key: member}

	for range maxScanAttempts {
		start, rankErr := r.rankAfter(ctx, lastKey, from)
		if rankErr != nil {
			return nil, rankErr
		}

		got, exact, readErr := r.readFrom(ctx, lastKey, start, from, end, want)
		if readErr != nil {
			return nil, readErr
		}

		if exact {
			return got, nil
		}
	}

	return nil, store.ErrScanMoved
}

// rankAfter is the rank of the first entry that sorts after the cursor.
func (r *Store) rankAfter(ctx context.Context, lastKey string, from cursorPos) (int64, error) {
	probe, err := r.cmds.ZProbe(ctx, lastKey, from.key, from.at)
	if err != nil {
		return 0, fmt.Errorf("probe rank: %w", err)
	}

	if probe.Held && probe.Score == from.at {
		return probe.Rank + 1, nil
	}

	// the cursor member is gone or has a new score: find its place among the entries of the cursor's second
	return r.search(ctx, lastKey, from, probe.Below, probe.Below+probe.Ties)
}

// search is the first rank in [low, high) of an entry that sorts after the cursor (high when there is none).
func (r *Store) search(ctx context.Context, lastKey string, from cursorPos, low, high int64) (int64, error) {
	for low < high {
		mid := low + (high-low)/halves

		members, err := r.cmds.ZRange(ctx, lastKey, mid, mid)
		if err != nil {
			return 0, fmt.Errorf("read rank: %w", err)
		}

		if len(members) == 0 || !from.before(members[0].Score, members[0].Name) {
			high = mid

			continue
		}

		low = mid + 1
	}

	return low, nil
}

// readFrom reads want entries by rank from start, with the entry of the rank before as a guard. It reports exact only
// when the answer proves the position: the guard does not sort after the cursor and the first entry read does. The
// entries from end on are cut off.
func (r *Store) readFrom(
	ctx context.Context, lastKey string, start int64, from cursorPos, end int64, want int,
) ([]store.KeyLastUsed, bool, error) {
	first, guard := start, start > 0
	if guard {
		first = start - 1
	}

	members, err := r.cmds.ZRange(ctx, lastKey, first, start+int64(want)-1)
	if err != nil {
		return nil, false, fmt.Errorf("read entries: %w", err)
	}

	if guard {
		if len(members) == 0 || from.after(members[0].Score, members[0].Name) {
			return nil, false, nil // the guard is gone, or sorts after the cursor: the ranks moved
		}

		members = members[1:]
	}

	if len(members) > 0 && !from.after(members[0].Score, members[0].Name) {
		return nil, false, nil // the first entry does not sort after the cursor: the ranks moved
	}

	var out []store.KeyLastUsed

	for _, entry := range members {
		if entry.Score >= end {
			break
		}

		out = append(out, toEntries([]Member{entry})[0])
	}

	return out, true, nil
}
