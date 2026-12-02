package redisstore

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

const (
	// scanCount is the COUNT of a SCAN: how many keys the server looks at in one round trip.
	scanCount = 1000
	// maxScanRounds ends a scan that never ends: the server would have to hold more than a billion keys.
	maxScanRounds = 1 << 20
)

// globMeta are the characters of the pattern of MATCH that a prefix must not carry as they are.
const globMeta = `\*?[]`

// pattern is the MATCH of the keys that start with prefix: its glob characters are taken as they are.
func pattern(prefix string) string {
	var out strings.Builder

	for i := range len(prefix) {
		if strings.IndexByte(globMeta, prefix[i]) >= 0 {
			out.WriteByte('\\')
		}

		out.WriteByte(prefix[i])
	}

	out.WriteByte('*')

	return out.String()
}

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

	match := pattern(prefix)

	var err error

	if cluster, ok := s.client.(*redis.ClusterClient); ok {
		err = cluster.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
			return scanNode(ctx, node, match, add)
		})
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
