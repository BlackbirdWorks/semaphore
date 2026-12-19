package postgresstore

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// firstCursorAt is the last use before every entry: the first page starts after (-1, "").
const firstCursorAt = int64(-1)

// Scan implements [store.Store]. The cursor names the last entry of the previous page by (last use, flag), and the
// next page is the keyset (last use, flag) > cursor, so a write between two pages moves no other entry; every page is
// one statement on the index of (flag set, last use, flag) when the column is `COLLATE "C"`, as the guide creates it.
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	ctx, cancel := s.bound(ctx)
	defer cancel()

	limit, err := page.Size()
	if err != nil {
		return store.KeyPage{}, wrap("scan", err)
	}

	afterAt, afterKey := firstCursorAt, ""

	if page.Cursor != "" {
		afterAt, afterKey, err = store.ParseCursor(flagSet, page.Cursor)
		if err != nil {
			return store.KeyPage{}, wrap("scan", err)
		}

		if !holdable(afterKey) {
			return store.KeyPage{}, wrap("scan", store.ErrInvalidPage)
		}
	}

	if !holdable(flagSet) {
		return store.KeyPage{}, nil
	}

	var entries []store.KeyLastUsed

	// the key is compared and ordered bytewise whatever collation its column has, as the other stores do: a page is
	// the same list on every store, and the cursor and the order agree
	sql := s.lastRows() + " AND last_used < $3 AND (last_used, flag COLLATE \"C\") > ($4, $5 COLLATE \"C\")" +
		" ORDER BY last_used, flag COLLATE \"C\" LIMIT $6"
	args := []any{flagSet, s.instant(), before.UTC().Unix(), afterAt, afterKey, int64(limit) + 1}

	err = s.run(ctx, sql, args, func(rows pgx.Rows) error {
		var (
			flag string
			secs int64
		)

		scanErr := rows.Scan(&flag, &secs)
		if scanErr != nil {
			return fmt.Errorf("scan row: %w", scanErr)
		}

		entries = append(entries, store.KeyLastUsed{Key: flag, At: time.Unix(secs, 0).UTC(), Seen: true})

		return nil
	})
	if err != nil {
		return store.KeyPage{}, wrap("scan", err)
	}

	out := store.KeyPage{}

	// one more than the page tells whether a next page exists
	if len(entries) > limit {
		entries = entries[:limit]
		last := entries[limit-1]
		out.Next = store.EncodeCursor(flagSet, last.At.Unix(), last.Key)
	}

	out.Keys = entries

	return out, nil
}
