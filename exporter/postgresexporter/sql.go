package postgresexporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// The suffixes of the two tables, after the prefix.
const (
	bucketsSuffix = "_buckets"
	lastSuffix    = "_last"
)

// The res column of a bucket: the granularity of its width, as the read contract numbers it.
const (
	resHour = int16(store.Hour)
	resDay  = int16(store.Day)
)

// maxNameBytes is the longest flag key or flag set name that is stored. Both names are columns of one primary key, and
// PostgreSQL refuses a B-tree entry above 2,704 bytes (SQLSTATE 54000, program_limit_exceeded; checked on a real
// server with names that do not compress: 1,300 bytes each pass, 1,500 each fail at a row size of 3,032). With two
// names of 1,024 bytes, the 8 bytes of the bucket start, the 2 of the resolution and the 32 of overhead that the
// server reported are 2,138 bytes at most, under the limit with a wide margin. One longer name would fail the whole
// multi-row statement on every flush, so it is left out like a name that the text type cannot hold.
const maxNameBytes = 1024

// rollbackTimeout bounds the rollback of a failed transaction, which runs after the context of the flush ended.
const rollbackTimeout = 5 * time.Second

// statement is one SQL statement with its arguments: every value is an argument, and the text holds only the
// identifiers that [tablesOf] checked, quoted by the driver.
type statement struct {
	sql  string
	args []any
}

// tables are the two tables of the exporter, as quoted identifiers.
type tables struct {
	buckets, last string
}

// bucketRows are the columns of the buckets table of one flush, as the arrays of one unnest.
type bucketRows struct {
	flagSets []string
	res      []int16
	starts   []time.Time
	flags    []string
	counts   []int64
	expires  []time.Time
}

// lastRows are the columns of the last use table of one flush.
type lastRows struct {
	flagSets []string
	flags    []string
	used     []int64
	expires  []*time.Time
}

// tablesOf checks the prefix (the default for an empty one) and quotes the names of the two tables. A name is quoted
// as an identifier by the driver after [storename.ValidPostgresIdentifier] accepted it: no other text of the setting
// enters a statement.
func tablesOf(prefix string) (tables, error) {
	if prefix == "" {
		prefix = DefaultTablePrefix
	}

	buckets, last := prefix+bucketsSuffix, prefix+lastSuffix
	if !storename.ValidPostgresIdentifier(buckets) || !storename.ValidPostgresIdentifier(last) {
		return tables{}, ErrInvalidTablePrefix
	}

	return tables{
		buckets: pgx.Identifier{buckets}.Sanitize(),
		last:    pgx.Identifier{last}.Sanitize(),
	}, nil
}

// CheckTablePrefix reports whether prefix (the default for an empty one) makes the two table names valid PostgreSQL
// names. The error is [ErrInvalidTablePrefix].
func CheckTablePrefix(prefix string) error {
	_, err := tablesOf(prefix)

	return err
}

// upserts are the statements of one flush, in the order they run. The rows are sorted by the primary key of their
// table (flag set, resolution, bucket start, flag; flag set, flag), so that replicas that flush the same keys lock the
// rows in the same order. A table with no row gets no statement. A flag whose flag set or key the tables cannot
// hold (see [holdable]) is left out of both tables, and counted in skipped: one such name would fail the whole array.
func (t tables) upserts(batch usagefold.Batch) ([]statement, int) {
	var (
		out     []statement
		skipped int
		buckets bucketRows
		last    lastRows
	)

	for _, name := range batch.SetNames() {
		set := batch.Sets[name]

		if !holdable(name) {
			skipped += len(set.FlagKeys())

			continue
		}

		var expires *time.Time
		if !set.LastExpireAt.IsZero() {
			expires = new(set.LastExpireAt.UTC())
		}

		buckets.add(name, resHour, set.Hours)
		buckets.add(name, resDay, set.Days)

		for _, flag := range set.FlagKeys() {
			if !holdable(flag) {
				skipped++

				continue
			}

			last.flagSets = append(last.flagSets, name)
			last.flags = append(last.flags, flag)
			last.used = append(last.used, set.Last[flag])
			last.expires = append(last.expires, expires)
		}
	}

	if len(buckets.flags) > 0 {
		out = append(out, statement{sql: t.upsertBuckets(), args: []any{
			buckets.flagSets, buckets.res, buckets.starts, buckets.flags, buckets.counts, buckets.expires,
		}})
	}

	if len(last.flags) > 0 {
		out = append(out, statement{sql: t.upsertLast(), args: []any{
			last.flagSets, last.flags, last.used, last.expires,
		}})
	}

	return out, skipped
}

// holdable reports whether the tables can hold the name: valid UTF-8, no NUL byte (SQLSTATE 22021 for the whole unnest
// otherwise) and at most [maxNameBytes] bytes.
func holdable(name string) bool {
	return len(name) <= maxNameBytes && utf8.ValidString(name) && strings.IndexByte(name, 0) < 0
}

// add appends the rows of the buckets of one flag set and resolution, oldest bucket first, flags in bytewise order.
func (r *bucketRows) add(flagSet string, res int16, held []usagefold.Bucket) {
	for _, bucket := range held {
		for _, flag := range bucket.FlagKeys() {
			if !holdable(flag) {
				continue
			}

			r.flagSets = append(r.flagSets, flagSet)
			r.res = append(r.res, res)
			r.starts = append(r.starts, bucket.Start.UTC())
			r.flags = append(r.flags, flag)
			r.counts = append(r.counts, bucket.Counts[flag])
			r.expires = append(r.expires, bucket.ExpireAt.UTC())
		}
	}
}

// upsertBuckets adds the counts, and keeps the later expiry. The rows come out of unnest in the order of their
// ordinal, which is the sorted order of the arrays.
func (t tables) upsertBuckets() string {
	return "INSERT INTO " + t.buckets + " AS t (flag_set, res, bucket_start, flag, n, expires_at) " +
		"SELECT u.flag_set, u.res, u.bucket_start, u.flag, u.n, u.expires_at " +
		"FROM unnest($1::text[], $2::smallint[], $3::timestamptz[], $4::text[], $5::bigint[], $6::timestamptz[]) " +
		"WITH ORDINALITY AS u(flag_set, res, bucket_start, flag, n, expires_at, ord) ORDER BY u.ord " +
		"ON CONFLICT (flag_set, res, bucket_start, flag) DO UPDATE SET " +
		"n = t.n + EXCLUDED.n, expires_at = GREATEST(t.expires_at, EXCLUDED.expires_at)"
}

// upsertLast moves the last use forward only. A NULL expiry is "never": it stays NULL, and a date never replaces it.
func (t tables) upsertLast() string {
	return "INSERT INTO " + t.last + " AS t (flag_set, flag, last_used, expires_at) " +
		"SELECT u.flag_set, u.flag, u.last_used, u.expires_at " +
		"FROM unnest($1::text[], $2::text[], $3::bigint[], $4::timestamptz[]) " +
		"WITH ORDINALITY AS u(flag_set, flag, last_used, expires_at, ord) ORDER BY u.ord " +
		"ON CONFLICT (flag_set, flag) DO UPDATE SET " +
		"last_used = GREATEST(t.last_used, EXCLUDED.last_used), " +
		"expires_at = CASE WHEN t.expires_at IS NULL OR EXCLUDED.expires_at IS NULL THEN NULL " +
		"ELSE GREATEST(t.expires_at, EXCLUDED.expires_at) END"
}

// deletes are the statements that remove the rows that expired before now, bounded by a transaction-local
// statement_timeout. The time is an argument, never now() of the server.
func (t tables) deletes(now time.Time, timeout time.Duration) []statement {
	ms := strconv.FormatInt(max(timeout.Milliseconds(), 1), 10)

	return []statement{
		{sql: "SELECT set_config('statement_timeout', $1, true)", args: []any{ms}},
		{sql: "DELETE FROM " + t.buckets + " WHERE expires_at < $1", args: []any{now.UTC()}},
		{sql: "DELETE FROM " + t.last + " WHERE expires_at < $1", args: []any{now.UTC()}},
	}
}

// write runs the statements in one transaction. The transaction is rolled back on every exit that is not a committed
// one: a failed statement or commit, and a panic of a statement.
func write(ctx context.Context, client Querier, statements []statement) error {
	txn, err := client.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}

	committed := false

	defer func() {
		if !committed {
			rollback(ctx, txn)
		}
	}()

	for _, stmt := range statements {
		err = txn.Exec(ctx, stmt.sql, stmt.args...)
		if err != nil {
			return fmt.Errorf("exec: %w", err)
		}
	}

	err = txn.Commit(ctx)
	if err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	committed = true

	return nil
}

// rollback ends the transaction on a context of its own: the context of the flush may be done, and the connection
// must not go back to the pool with the transaction open. Its failure changes nothing, the pool discards the
// connection of a failed transaction.
func rollback(ctx context.Context, txn Tx) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()

	err := txn.Rollback(ctx)
	if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "the rollback of the failed transaction did not finish",
			slogkit.Err(err))
	}
}
