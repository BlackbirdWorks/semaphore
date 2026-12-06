package kvstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Sizes of the reads an adapter makes.
const (
	// FieldChunk is the number of fields of one HMGET or ZMSCORE.
	FieldChunk = 1000
	// ScanCount is the COUNT hint of HSCAN and ZSCAN.
	ScanCount = 1000
	// ScanWindow is the number of buckets scanned together.
	ScanWindow = 32
)

// Errors of the adapters; each adapter exports the same values.
var (
	// ErrUnexpectedReply is returned for an answer that has not the shape of the command.
	ErrUnexpectedReply = errors.New("usage: unexpected reply")
	// ErrScanMoved is returned by Scan when concurrent writes moved the sorted set under every attempt to read a page
	// at the cursor. The scan is exact or fails: no page is returned that may skip or repeat an entry. A retry may
	// succeed. It is wrapped in [ErrStore] of the usage package.
	ErrScanMoved = errors.New("usage: the last-use set kept changing under the scan, retry")
	// ErrBadResolution is returned for a granularity that is neither hour nor day.
	ErrBadResolution = errors.New("usage: unknown granularity")
)

// Member is an entry of a sorted set: the flag and its score (whole seconds).
type Member struct {
	Name  string
	Score int64
}

// Probe is what one pipelined round trip says about a cursor member of the last-use set.
type Probe struct {
	// Held reports that the member is in the set; Score is then its score and Rank its rank.
	Held  bool
	Score int64
	Rank  int64
	// Below counts the entries with a score under the cursor's score, Ties those with exactly that score.
	Below int64
	Ties  int64
}

// Commands are the reads of an adapter, in the dialect of its client. Every method returns the error of the client
// as it is (or reduced to a class by the adapter); the shared code adds the context of the call.
type Commands interface {
	// HMGet reads the named flags of each hash in one pipeline: one map for each key, with the flags that have a count.
	HMGet(ctx context.Context, keys, flags []string) ([]map[string]int64, error)
	// HScanWindow reads every field of the hashes with HSCAN, all together, and calls visit with the complete map of a
	// hash (by its index in keys) as soon as its scan ends. A field seen twice by the scan counts once.
	HScanWindow(ctx context.Context, keys []string, visit func(i int, counts map[string]int64)) error
	// ZMScore reads the scores of the members and calls visit for each one that has one.
	ZMScore(ctx context.Context, key string, members []string, visit func(member string, score int64)) error
	// ZScanAll reads the whole sorted set and calls visit for each entry (an entry seen twice is visited twice).
	ZScanAll(ctx context.Context, key string, visit func(member string, score int64)) error
	// ZRangeByScore reads the first want entries with a score below end (exclusive), oldest first.
	ZRangeByScore(ctx context.Context, key string, end int64, want int) ([]Member, error)
	// ZProbe asks, in one pipeline, ZSCORE and ZRANK of the member, and ZCOUNT of the scores below score and equal to it.
	ZProbe(ctx context.Context, key, member string, score int64) (Probe, error)
	// ZRange reads the entries of the ranks first to last (both included).
	ZRange(ctx context.Context, key string, first, last int64) ([]Member, error)
}

// Store implements [store.Store] on [Commands]. It is safe for concurrent use when the commands are.
type Store struct {
	cmds   Commands
	layout layout.Layout
	kind   string
}

var _ store.Store = (*Store)(nil)

// New returns the store on the commands of an adapter of the given kind ("valkey", "redis"); the kind names the
// adapter in the text of an error.
func New(cmds Commands, keys layout.Layout, kind string) *Store {
	return &Store{cmds: cmds, layout: keys, kind: kind}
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
		if err != nil {
			err = r.wrap("counts scan", err)
		}
	} else {
		perBucket, err = r.cmds.HMGet(ctx, names, keys)
		if err != nil {
			err = r.wrap("counts", err)
		}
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
	visit := func(key string, score int64) { seen[key] = time.Unix(score, 0).UTC() }

	if len(keys) == 0 {
		err := r.cmds.ZScanAll(ctx, lastKey, visit)
		if err != nil {
			return nil, r.wrap("last used scan", err)
		}

		out := make([]store.KeyLastUsed, 0, len(seen))
		for _, key := range slices.Sorted(maps.Keys(seen)) {
			out = append(out, store.KeyLastUsed{Key: key, At: seen[key], Seen: true})
		}

		return out, nil
	}

	err := r.cmds.ZMScore(ctx, lastKey, keys, visit)
	if err != nil {
		return nil, r.wrap("last used", err)
	}

	out := make([]store.KeyLastUsed, len(keys))
	for i, key := range keys {
		at, ok := seen[key]
		out[i] = store.KeyLastUsed{Key: key, At: at, Seen: ok}
	}

	return out, nil
}

func (r *Store) wrap(op string, err error) error {
	return fmt.Errorf("usage %s adapter: %s: %w", r.kind, op, err)
}

// scanAll scans the buckets [ScanWindow] at a time.
func (r *Store) scanAll(ctx context.Context, names []string, visit func(i int, counts map[string]int64)) error {
	for from := 0; from < len(names); from += ScanWindow {
		window := names[from:min(from+ScanWindow, len(names))]

		err := r.cmds.HScanWindow(ctx, window, func(i int, counts map[string]int64) { visit(from+i, counts) })
		if err != nil {
			return fmt.Errorf("%w", err)
		}
	}

	return nil
}
