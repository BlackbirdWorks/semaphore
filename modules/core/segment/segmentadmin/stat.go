package segmentadmin

import (
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// DefaultScanLimit is the most keys that Stat counts of a keys layout segment.
const DefaultScanLimit = 100_000

// Stats is what Stat tells of a segment.
type Stats struct {
	Version    string
	Count      int64
	TTL        time.Duration
	LockTTL    time.Duration
	Exists     bool
	AtLeast    bool
	HasVersion bool
	LockHeld   bool
}

// Stat reads the existence, the cardinality, the version and the ttl of a segment. A keys layout segment is counted by
// SCAN, up to scanLimit keys (zero means [DefaultScanLimit]).
func Stat(ctx context.Context, store Store, target *Target, scanLimit int) (*Stats, error) {
	if scanLimit <= 0 {
		scanLimit = DefaultScanLimit
	}

	out := &Stats{}

	var err error
	if target.Layout == redisproto.LayoutKeys {
		err = statKeys(ctx, store, target, scanLimit, out)
	} else {
		err = statSet(ctx, store, target, out)
	}

	if err != nil {
		return nil, err
	}

	if target.Layout != redisproto.LayoutKeys {
		keys, keysErr := ImportKeys(target.Key, "")
		if keysErr != nil {
			return nil, keysErr
		}

		out.LockHeld, out.LockTTL, err = store.KeyTTL(ctx, keys.Lock)
		if err != nil {
			return nil, fmt.Errorf("read the import lock: %w", err)
		}
	}

	if target.VersionKey != "" {
		out.Version, out.HasVersion, err = store.Value(ctx, target.VersionKey)
		if err != nil {
			return nil, fmt.Errorf("read the version key: %w", err)
		}
	}

	return out, nil
}

func statKeys(ctx context.Context, store Store, target *Target, scanLimit int, out *Stats) error {
	count, more, err := store.CountKeys(ctx, target.Key, scanLimit)
	if err != nil {
		return fmt.Errorf("count the keys: %w", err)
	}

	out.Count, out.AtLeast, out.Exists = int64(count), more, count > 0

	return nil
}

func statSet(ctx context.Context, store Store, target *Target, out *Stats) error {
	exists, ttl, err := store.KeyTTL(ctx, target.Key)
	if err != nil {
		return fmt.Errorf("read the key: %w", err)
	}

	out.Exists, out.TTL = exists, ttl

	if exists {
		out.Count, err = store.SCard(ctx, target.Key)
		if err != nil {
			return fmt.Errorf("read the cardinality: %w", err)
		}
	}

	return nil
}
