package valkey

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"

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
// the call fails with [ErrScanMoved].
func (r *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	limit, err := page.Size()
	if err != nil {
		return store.KeyPage{}, fmt.Errorf("usage valkey adapter: scan: %w", err)
	}

	lastKey := r.layout.LastKey(flagSet)
	end := before.UTC().Unix() // exclusive: a use at whole second S is listed when S < end

	var entries []store.KeyLastUsed

	if page.Cursor == "" {
		entries, err = r.firstEntries(ctx, lastKey, end, limit+1)
	} else {
		entries, err = r.entriesAfter(ctx, flagSet, lastKey, page.Cursor, end, limit+1)
	}

	if err != nil {
		return store.KeyPage{}, fmt.Errorf("usage valkey adapter: scan: %w", err)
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
	cmd := r.client.B().Zrangebyscore().Key(lastKey).Min("-inf").Max("("+strconv.FormatInt(end, 10)).
		Withscores().Limit(0, int64(want)).Build()

	scores, err := r.client.Do(ctx, cmd).AsZScores()
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	return toEntries(scores), nil
}

func toEntries(scores []valkey.ZScore) []store.KeyLastUsed {
	out := make([]store.KeyLastUsed, len(scores))
	for i, entry := range scores {
		out[i] = store.KeyLastUsed{Key: entry.Member, At: time.Unix(int64(entry.Score), 0).UTC(), Seen: true}
	}

	return out
}

// entriesAfter reads up to want entries that sort after the cursor and below end. It takes the rank of the first entry
// after the cursor, then reads by rank in ONE command that starts one rank earlier. The answer is used only when it
// proves its own position: the entry at the rank before does not sort after the cursor and the entry at the rank sorts
// after it. Two neighbours in one answer of one command are one state of the set, so the entries read are exactly the
// entries after the cursor, whatever was written since the rank was taken. Any other answer means that a write moved
// the ranks: the rank is taken again, and after [maxScanAttempts] failures the scan fails with [ErrScanMoved] instead
// of returning a page that may skip or repeat an entry.
func (r *Store) entriesAfter(
	ctx context.Context, flagSet, lastKey, cursor string, end int64, want int,
) ([]store.KeyLastUsed, error) {
	second, member, err := store.ParseCursor(flagSet, cursor)
	if err != nil {
		return nil, fmt.Errorf("%w", err)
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

	return nil, ErrScanMoved
}

// rankAfter is the rank of the first entry that sorts after the cursor.
func (r *Store) rankAfter(ctx context.Context, lastKey string, from cursorPos) (int64, error) {
	score := strconv.FormatInt(from.at, 10)
	b := r.client.B()
	res := r.client.DoMulti(ctx,
		b.Zscore().Key(lastKey).Member(from.key).Build(),
		b.Zrank().Key(lastKey).Member(from.key).Build(),
		b.Zcount().Key(lastKey).Min("-inf").Max("("+score).Build(),
		b.Zcount().Key(lastKey).Min(score).Max(score).Build(),
	)

	held, err := res[0].ToMessage()
	if err != nil && !valkey.IsValkeyNil(err) {
		return 0, fmt.Errorf("%w", err)
	}

	if err == nil && !held.IsNil() {
		current, scoreErr := held.AsFloat64()
		if scoreErr != nil {
			return 0, fmt.Errorf("%w: %w", ErrUnexpectedReply, scoreErr)
		}

		if int64(current) == from.at {
			rank, rankErr := res[1].AsInt64()
			if rankErr != nil {
				return 0, fmt.Errorf("%w", rankErr)
			}

			return rank + 1, nil
		}
	}

	// the cursor member is gone or has a new score: find its place among the entries of the cursor's second
	below, err := res[2].AsInt64()
	if err != nil {
		return 0, fmt.Errorf("%w", err)
	}

	ties, err := res[3].AsInt64()
	if err != nil {
		return 0, fmt.Errorf("%w", err)
	}

	return r.search(ctx, lastKey, from, below, below+ties)
}

// search is the first rank in [low, high) of an entry that sorts after the cursor (high when there is none).
func (r *Store) search(ctx context.Context, lastKey string, from cursorPos, low, high int64) (int64, error) {
	for low < high {
		mid := low + (high-low)/halves

		scores, err := r.zrange(ctx, lastKey, mid, mid)
		if err != nil {
			return 0, err
		}

		if len(scores) == 0 || !from.before(int64(scores[0].Score), scores[0].Member) {
			high = mid

			continue
		}

		low = mid + 1
	}

	return low, nil
}

// zrange reads the entries of the ranks first to last (both included).
func (r *Store) zrange(ctx context.Context, lastKey string, first, last int64) ([]valkey.ZScore, error) {
	cmd := r.client.B().Zrange().Key(lastKey).Start(strconv.FormatInt(first, 10)).Stop(strconv.FormatInt(last, 10)).
		Withscores().Build()

	scores, err := r.client.Do(ctx, cmd).AsZScores()
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	return scores, nil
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

	scores, err := r.zrange(ctx, lastKey, first, start+int64(want)-1)
	if err != nil {
		return nil, false, err
	}

	if guard {
		if len(scores) == 0 || from.after(int64(scores[0].Score), scores[0].Member) {
			return nil, false, nil // the guard is gone, or sorts after the cursor: the ranks moved
		}

		scores = scores[1:]
	}

	if len(scores) > 0 && !from.after(int64(scores[0].Score), scores[0].Member) {
		return nil, false, nil // the first entry does not sort after the cursor: the ranks moved
	}

	var out []store.KeyLastUsed

	for _, entry := range scores {
		if int64(entry.Score) >= end {
			break
		}

		out = append(out, toEntries([]valkey.ZScore{entry})[0])
	}

	return out, true, nil
}
