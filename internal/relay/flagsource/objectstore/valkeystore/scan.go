package valkeystore

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

const (
	// scanCount is the COUNT of a SCAN: how many keys the server looks at in one round trip.
	scanCount = 1000
	// maxScanRounds ends a scan that never ends: the server would have to hold more than a billion keys.
	maxScanRounds = 1 << 20
	// rolePrimary is the first element of the answer of ROLE on a primary.
	rolePrimary = "master"
)

// scan returns the keys that start with prefix, sorted. SCAN guarantees every key that exists for the whole scan, and
// may return one more than once, or a key that was added or removed while it ran: the set is the keys the server named,
// each once. On a cluster every primary is scanned.
func (s *Store) scan(ctx context.Context, prefix string) ([]string, error) {
	client, err := s.conn(ctx)
	if err != nil {
		return nil, err
	}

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

	if client.Mode() == valkey.ClientModeCluster {
		err = scanPrimaries(ctx, client, match, add)
	} else {
		err = scanNode(ctx, client, match, add)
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

// scanPrimaries scans each primary of a cluster, one after the other: a replica holds the keys of its primary, so it is
// skipped. A scan that reached no primary is a failure, never an empty listing.
func scanPrimaries(ctx context.Context, client valkey.Client, match string, add func([]string)) error {
	scanned := 0

	for _, node := range client.Nodes() {
		role, err := node.Do(ctx, node.B().Role().Build()).ToArray()
		if err != nil {
			return fmt.Errorf("role: %w", err)
		}

		if len(role) == 0 {
			continue
		}

		name, nameErr := role[0].ToString()
		if nameErr != nil || name != rolePrimary {
			continue
		}

		err = scanNode(ctx, node, match, add)
		if err != nil {
			return err
		}

		scanned++
	}

	// a cluster in a failover, or a topology with no primary, has no complete listing: an empty one would read as every
	// object deleted
	if scanned == 0 {
		return fmt.Errorf("scan: %w", storekit.NoPrimaryScanned())
	}

	return nil
}

// scanNode runs the cursor loop of SCAN to its end on one node.
func scanNode(ctx context.Context, node valkey.Client, match string, add func([]string)) error {
	var cursor uint64

	for range maxScanRounds {
		entry, err := node.Do(ctx, node.B().Scan().Cursor(cursor).Match(match).Count(scanCount).Build()).AsScanEntry()
		if err != nil {
			return fmt.Errorf("scan: %w", err)
		}

		add(entry.Elements)

		if entry.Cursor == 0 {
			return nil
		}

		err = storekit.CheckNextToken(strconv.FormatUint(cursor, 10), strconv.FormatUint(entry.Cursor, 10))
		if err != nil {
			return fmt.Errorf("scan: %w", err)
		}

		cursor = entry.Cursor
	}

	return fmt.Errorf("scan: %w", &objectstore.FetchError{
		Err: storekit.ErrListLoop, Reason: objectstore.ReasonError, Retryable: true,
	})
}
