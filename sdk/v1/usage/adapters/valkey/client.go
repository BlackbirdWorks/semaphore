// Package valkey is the Valkey adapter of the usage store port: it reads the keys that the relay's valkey usage
// exporter writes (see package layout) with a pipelined valkey-go client. It only fetches; every query decision
// (bucket choice, summing, paging arithmetic) is made by the usage client.
//
// The adapter never closes the client and adds no spans: the caller's client carries the instrumentation. Cost: named
// keys are one pipelined round trip per call (one HMGET per bucket and 1,000 keys); a whole flag set uses HSCAN pages
// of 1,000 fields, 32 buckets at a time.
package valkey

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Errors of the adapter; test them with [errors.Is].
var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("usage: nil valkey client")
	// ErrUnexpectedReply is returned for an answer that has not the shape of the command.
	ErrUnexpectedReply = errors.New("usage: unexpected reply")
	// ErrBadResolution is returned for a granularity that is neither hour nor day.
	ErrBadResolution = errors.New("usage: unknown granularity")
)

// Store implements [store.Store] on a Valkey client. It is safe for concurrent use.
type Store struct {
	client valkey.Client
	layout layout.Layout
}

var _ store.Store = (*Store)(nil)

// New returns the adapter on the client for a key prefix (empty takes [layout.DefaultPrefix]). A nil client is
// [ErrNilClient]; a prefix with a brace is [layout.ErrBadPrefix].
func New(client valkey.Client, prefix string) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	keys, err := layout.New(prefix)
	if err != nil {
		return nil, fmt.Errorf("usage valkey adapter: %w", err)
	}

	return &Store{client: client, layout: keys}, nil
}

// Counts implements [store.Store].
func (r *Store) Counts(
	ctx context.Context, flagSet string, res store.Granularity, from, until time.Time, keys []string,
) ([]store.KeySeries, error) {
	var buckets []layout.BucketKey

	step := res.Step()
	from, until = res.Align(from, until)

	for at := from; at.Before(until); at = at.Add(step) {
		switch res {
		case store.Hour:
			buckets = append(buckets, r.layout.HourBucket(flagSet, at))
		case store.Day:
			buckets = append(buckets, r.layout.DayBucket(flagSet, at))
		default:
			return nil, fmt.Errorf("%w: %d", ErrBadResolution, int(res))
		}
	}

	names := make([]string, len(buckets))
	for i, held := range buckets {
		names[i] = held.Key
	}

	perBucket := make([]map[string]int64, len(names))

	var err error

	if len(keys) == 0 {
		err = r.scanAll(ctx, names, func(i int, counts map[string]int64) { perBucket[i] = counts })
	} else {
		perBucket, err = r.hmget(ctx, names, keys)
	}

	if err != nil {
		return nil, err
	}

	return assemble(buckets, perBucket, keys), nil
}

// assemble makes the zero-filled series of the keys (or of every key seen when keys is empty, sorted).
func assemble(buckets []layout.BucketKey, perBucket []map[string]int64, keys []string) []store.KeySeries {
	if len(keys) == 0 {
		seen := map[string]struct{}{}

		for _, held := range perBucket {
			for key := range held {
				seen[key] = struct{}{}
			}
		}

		keys = slices.Sorted(maps.Keys(seen))
	}

	out := make([]store.KeySeries, len(keys))

	for pos, key := range keys {
		series := store.KeySeries{Key: key, Buckets: make([]store.Bucket, len(buckets))}
		for i, held := range buckets {
			series.Buckets[i] = store.Bucket{Start: held.Start, Count: perBucket[i][key]}
		}

		out[pos] = series
	}

	return out
}

// LastUsed implements [store.Store].
func (r *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	lastKey := r.layout.LastKey(flagSet)
	seen := map[string]time.Time{}

	if len(keys) == 0 {
		err := r.zscanAll(ctx, lastKey, seen)
		if err != nil {
			return nil, err
		}

		out := make([]store.KeyLastUsed, 0, len(seen))
		for _, key := range slices.Sorted(maps.Keys(seen)) {
			out = append(out, store.KeyLastUsed{Key: key, At: seen[key], Seen: true})
		}

		return out, nil
	}

	err := r.zmscore(ctx, lastKey, keys, func(key string, at time.Time) { seen[key] = at })
	if err != nil {
		return nil, err
	}

	out := make([]store.KeyLastUsed, len(keys))
	for i, key := range keys {
		at, ok := seen[key]
		out[i] = store.KeyLastUsed{Key: key, At: at, Seen: ok}
	}

	return out, nil
}

// scanCommands is the most commands of one Scan: the ties of the cursor second, then the later seconds.
const scanCommands = 2

// Scan implements [store.Store]. The cursor names the last entry of the previous page by (score, member): the next
// page holds the members of that score that sort after the member (Valkey orders equal scores bytewise), then the
// higher scores, so a write between two pages moves no other entry.
func (r *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	limit, err := page.Size()
	if err != nil {
		return store.KeyPage{}, fmt.Errorf("usage valkey adapter: scan: %w", err)
	}

	paged := page.Cursor != ""

	var (
		afterAt  int64
		afterKey string
	)

	if paged {
		afterAt, afterKey, err = store.ParseCursor(page.Cursor)
	}

	if err != nil {
		return store.KeyPage{}, fmt.Errorf("usage valkey adapter: scan: %w", err)
	}

	lastKey := r.layout.LastKey(flagSet)
	end := before.UTC().Unix() // exclusive: a use at whole second S is listed when S < end
	lower := "-inf"
	cmds := make([]valkey.Completed, 0, scanCommands)

	if paged {
		if afterAt >= end {
			return store.KeyPage{}, nil
		}

		// the members that share the score of the cursor and sort after it
		score := strconv.FormatInt(afterAt, 10)
		cmds = append(cmds, r.client.B().Zrangebyscore().Key(lastKey).Min(score).Max(score).Withscores().Build())
		lower = strconv.FormatInt(afterAt+1, 10)
	}

	// one more than the page tells whether a next page exists
	cmds = append(cmds, r.client.B().Zrangebyscore().Key(lastKey).Min(lower).Max("("+strconv.FormatInt(end, 10)).
		Withscores().Limit(0, int64(limit)+1).Build())

	var entries []store.KeyLastUsed

	for i, row := range r.client.DoMulti(ctx, cmds...) {
		scores, scoreErr := row.AsZScores()
		if scoreErr != nil {
			return store.KeyPage{}, fmt.Errorf("usage valkey adapter: scan: %w", scoreErr)
		}

		for _, entry := range scores {
			if i == 0 && paged && entry.Member <= afterKey {
				continue
			}

			entries = append(entries, store.KeyLastUsed{
				Key: entry.Member, At: time.Unix(int64(entry.Score), 0).UTC(), Seen: true,
			})
		}
	}

	out := store.KeyPage{}

	if len(entries) > limit {
		entries = entries[:limit]
		last := entries[limit-1]
		out.Next = store.EncodeCursor(last.At.Unix(), last.Key)
	}

	out.Keys = entries

	return out, nil
}
