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
	// ErrScanMoved is returned by Scan when concurrent writes moved the sorted set under every attempt to read a page
	// at the cursor. The scan is exact or fails: no page is returned that may skip or repeat an entry. A retry may
	// succeed. It is wrapped in [ErrStore] of the usage package.
	ErrScanMoved = errors.New("usage: the last-use set kept changing under the scan, retry")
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
