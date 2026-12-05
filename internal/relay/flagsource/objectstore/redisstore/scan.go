package redisstore

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

const (
	// scanCount is the COUNT of a SCAN: how many keys the server looks at in one round trip.
	scanCount = 1000
	// maxScanRounds ends a scan that never ends: the server would have to hold more than a billion keys.
	maxScanRounds = 1 << 20
	// minSlotParts is the least number of parts of a range of slots: its first slot, its last slot and its master.
	minSlotParts = 3
)

// scan returns the keys that start with prefix, sorted. SCAN guarantees every key that exists for the whole scan, and
// may return one more than once, or a key that was added or removed while it ran: the set is the keys the server named,
// each once. On a cluster every master is scanned.
func (s *Store) scan(ctx context.Context, prefix string) ([]string, error) {
	found := map[string]struct{}{}

	var mu sync.Mutex

	add := func(keys []string) {
		mu.Lock()
		defer mu.Unlock()

		for _, key := range keys {
			found[key] = struct{}{}
		}
	}

	match := storekit.KeyPattern(prefix)

	var err error

	if s.cluster != nil {
		err = s.checkSlots(ctx)
		if err != nil {
			return nil, classify(ctx, err)
		}

		var masters atomic.Int64

		err = s.cluster.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
			masters.Add(1)

			return scanNode(ctx, node, match, add)
		})

		// a cluster with no master has no complete listing: an empty one would read as every object deleted
		if err == nil && masters.Load() == 0 {
			err = fmt.Errorf("scan: %w", storekit.NoPrimaryScanned())
		}
	} else {
		err = scanNode(ctx, s.client, match, add)
	}

	if err != nil {
		return nil, classify(ctx, err)
	}

	keys := make([]string, 0, len(found))
	for key := range found {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	return keys, nil
}

// scanNode runs the cursor loop of SCAN to its end on one node.
func scanNode(ctx context.Context, node redis.Cmdable, match string, add func([]string)) error {
	var cursor uint64

	for range maxScanRounds {
		keys, next, err := node.Scan(ctx, cursor, match, scanCount).Result()
		if err != nil {
			return fmt.Errorf("scan: %w", err)
		}

		add(keys)

		if next == 0 {
			return nil
		}

		err = storekit.CheckNextToken(strconv.FormatUint(cursor, 10), strconv.FormatUint(next, 10))
		if err != nil {
			return fmt.Errorf("scan: %w", err)
		}

		cursor = next
	}

	return fmt.Errorf("scan: %w", &objectstore.FetchError{
		Err: storekit.ErrListLoop, Reason: objectstore.ReasonError, Retryable: true,
	})
}

// checkSlots fails the listing of a cluster whose view leaves slots out: the masters it names hold only part of the
// keys, and a short listing would read as the keys of the rest deleted. It asks CLUSTER SLOTS as it is, which every
// server version answers (the typed command is deprecated for CLUSTER SHARDS, which a server before 7.0 lacks).
func (s *Store) checkSlots(ctx context.Context) error {
	ranges, err := s.cluster.Do(ctx, "CLUSTER", "SLOTS").Slice()
	if err != nil {
		return fmt.Errorf("cluster slots: %w", err)
	}

	var covered int64

	for _, entry := range ranges {
		covered += slotSpan(entry)
	}

	err = storekit.CheckSlotCoverage(covered)
	if err != nil {
		return fmt.Errorf("cluster slots: %w", err)
	}

	return nil
}

// slotSpan is the number of slots of one range of CLUSTER SLOTS, [first, last, master, replicas...]: 0 for one that is
// malformed.
func slotSpan(entry any) int64 {
	parts, ok := entry.([]any)
	if !ok || len(parts) < minSlotParts {
		return 0
	}

	first, firstOK := parts[0].(int64)
	last, lastOK := parts[1].(int64)

	if !firstOK || !lastOK || last < first {
		return 0
	}

	return last - first + 1
}
