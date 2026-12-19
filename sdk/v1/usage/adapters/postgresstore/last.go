package postgresstore

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// lastRows is the statement of the last uses: a row without an expiry never expires.
func (s *Store) lastRows() string {
	return "SELECT flag, last_used FROM " + s.last + " WHERE flag_set = $1 AND (expires_at IS NULL OR expires_at > $2)"
}

// LastUsed implements [store.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	ctx, cancel := s.bound(ctx)
	defer cancel()

	seen := map[string]time.Time{}

	if holdable(flagSet) {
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
	args := []any{flagSet, s.instant()}
	visit := func(rows pgx.Rows) error {
		var (
			flag string
			secs int64
		)

		err := rows.Scan(&flag, &secs)
		if err != nil {
			return fmt.Errorf("scan row: %w", err)
		}

		seen[flag] = time.Unix(secs, 0).UTC()

		return nil
	}

	if len(keys) == 0 {
		return s.run(ctx, s.lastRows(), args, visit)
	}

	named := slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return !holdable(key) })

	for chunk := range slices.Chunk(named, keyChunk) {
		err := s.run(ctx, s.lastRows()+" AND flag = ANY($3)", append(slices.Clone(args), chunk), visit)
		if err != nil {
			return err
		}
	}

	return nil
}
