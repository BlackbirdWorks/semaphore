package valkeystore

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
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
	// minSlotParts is the least number of parts of a range of slots: its first slot, its last slot and its primary.
	minSlotParts = 3
	// primaryAt is where a range of slots names its primary.
	primaryAt = 2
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
// not asked. The primaries are the ones that the slots of the cluster name (one CLUSTER SLOTS, so a replica that is
// down does not stop a listing), each found among the nodes of the client; one that is not found, or that cannot be
// scanned, fails the listing. A scan that reached no primary is a failure, never an empty listing.
func scanPrimaries(ctx context.Context, client valkey.Client, match string, add func([]string)) error {
	slots, err := client.Do(ctx, client.B().ClusterSlots().Build()).ToArray()
	if err != nil {
		return fmt.Errorf("cluster slots: %w", err)
	}

	nodes := client.Nodes()
	done := map[string]struct{}{}

	var covered int64

	for _, slot := range slots {
		covered += slotSpan(slot)

		host, port, ok := primaryOf(slot)
		if !ok {
			return fmt.Errorf("cluster slots: %w", storekit.NoPrimaryScanned())
		}

		addr, found := nodeAddress(nodes, host, port)
		if !found {
			return fmt.Errorf("cluster nodes: %w", storekit.NoPrimaryScanned())
		}

		if _, scanned := done[addr]; scanned {
			continue
		}

		err = scanNode(ctx, nodes[addr], match, add)
		if err != nil {
			return err
		}

		done[addr] = struct{}{}
	}

	// a cluster in a failover, or a topology with no primary, has no complete listing: an empty one would read as every
	// object deleted
	if len(done) == 0 {
		return fmt.Errorf("scan: %w", storekit.NoPrimaryScanned())
	}

	// the ranges name the primaries: a view that leaves slots out is a listing of part of the keys
	err = storekit.CheckSlotCoverage(covered)
	if err != nil {
		return fmt.Errorf("cluster slots: %w", err)
	}

	return nil
}

// slotSpan is the number of slots of one range of CLUSTER SLOTS, 0 for one that is malformed.
func slotSpan(slot valkey.ValkeyMessage) int64 {
	parts, err := slot.ToArray()
	if err != nil || len(parts) < minSlotParts {
		return 0
	}

	first, firstErr := parts[0].AsInt64()
	last, lastErr := parts[1].AsInt64()

	if firstErr != nil || lastErr != nil || last < first {
		return 0
	}

	return last - first + 1
}

// primaryOf is the host and the port of the primary of one range of slots of CLUSTER SLOTS: [start, end, [host, port,
// ...], replicas...].
func primaryOf(slot valkey.ValkeyMessage) (string, int64, bool) {
	parts, err := slot.ToArray()
	if err != nil || len(parts) < minSlotParts {
		return "", 0, false
	}

	primary, err := parts[primaryAt].ToArray()
	if err != nil || len(primary) < 2 {
		return "", 0, false
	}

	host, hostErr := primary[0].ToString()
	port, portErr := primary[1].AsInt64()

	return host, port, hostErr == nil && portErr == nil
}

// nodeAddress is the address among the nodes of the client of a primary that CLUSTER SLOTS names. A server that names
// itself with an empty host (it is the one that answered) matches a node by its port.
func nodeAddress(nodes map[string]valkey.Client, host string, port int64) (string, bool) {
	suffix := ":" + strconv.FormatInt(port, 10)

	if host != "" {
		_, found := nodes[net.JoinHostPort(host, strconv.FormatInt(port, 10))]

		return net.JoinHostPort(host, strconv.FormatInt(port, 10)), found
	}

	for addr := range nodes {
		if strings.HasSuffix(addr, suffix) {
			return addr, true
		}
	}

	return "", false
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
