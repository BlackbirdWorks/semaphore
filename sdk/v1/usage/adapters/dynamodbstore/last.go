package dynamodbstore

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/dynamoitems"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// LastUsed implements [store.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	ctx, cancel := s.bound(ctx)
	defer cancel()

	seen := map[string]time.Time{}

	if dynamoschema.HoldableSet(flagSet) {
		err := s.fillLast(ctx, seen, flagSet, keys)
		if err != nil {
			return nil, wrap("last used", err)
		}
	}

	if len(keys) == 0 {
		out := make([]store.KeyLastUsed, 0, len(seen))

		for _, key := range slices.Sorted(maps.Keys(seen)) {
			out = append(out, store.KeyLastUsed{Key: key, At: seen[key], Seen: true})
		}

		return out, nil
	}

	out := make([]store.KeyLastUsed, len(keys))

	for i, key := range keys {
		at, ok := seen[key]
		out[i] = store.KeyLastUsed{Key: key, At: at, Seen: ok}
	}

	return out, nil
}

// fillLast reads the last uses into seen.
func (s *Store) fillLast(ctx context.Context, seen map[string]time.Time, flagSet string, keys []string) error {
	now := s.items.Instant()

	var mu sync.Mutex

	keep := func(held item) {
		got, ok := dynamoitems.ReadLast(held, flagSet, now)
		if !ok {
			return
		}

		mu.Lock()
		defer mu.Unlock()

		seen[got.Flag] = time.Unix(got.At, 0).UTC()
	}

	if len(keys) == 0 {
		return wrapped(dynamoitems.Guarded(func() error {
			return s.items.QueryAll(
				ctx,
				s.items.PartitionQuery(dynamoschema.LastPK(flagSet), now),
				func(held item) bool {
					keep(held)

					return true
				},
			)
		}))
	}

	partition := dynamoschema.LastPK(flagSet)
	named := namedKeys(keys, dynamoschema.HoldableFlag)
	wanted := make([]item, len(named))

	for i, key := range named {
		wanted[i] = dynamoitems.KeyOf(partition, key)
	}

	return wrapped(dynamoitems.RunAll(ctx, s.items.BatchGet(wanted, keep)))
}
