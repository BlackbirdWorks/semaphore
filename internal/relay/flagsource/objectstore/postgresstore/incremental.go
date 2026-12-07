package postgresstore

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// UpdatedColumn is the name of the column that holds the update time of a row. It is not a setting: a table opts in to
// incremental reads by having it (a timestamptz that a trigger sets, see the package documentation).
const UpdatedColumn = "updated_at"

// capability is what the table of a key offers.
type capability int

const (
	// capReady: the table has the column and the trigger, so a pass reads only the rows changed since the last one.
	capReady capability = iota + 1
	// capNoTable: the table is not there; the read says so.
	capNoTable
	// capNoColumn: the table has no timestamptz column updated_at.
	capNoColumn
	// capNoTrigger: the table has the column but no enabled BEFORE INSERT OR UPDATE row trigger, so nothing keeps the
	// column current.
	capNoTrigger
)

// triggerBits is the tgtype of a trigger that fires for each row (1), before (2), on insert (4) and on update (16).
const triggerBits = "23"

// probeSQL asks the catalog about the table named by $1 (a quoted, qualified name): does it exist, has it a timestamptz
// column updated_at, and has it an enabled BEFORE INSERT OR UPDATE row trigger. Every role may read the catalog.
const probeSQL = "SELECT to_regclass($1) IS NOT NULL, " +
	"EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid = to_regclass($1) AND a.attname = '" + UpdatedColumn +
	"' AND a.atttypid = 'pg_catalog.timestamptz'::regtype AND a.attnum > 0 AND NOT a.attisdropped), " +
	"EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = to_regclass($1) AND NOT t.tgisinternal " +
	"AND t.tgenabled <> 'D' AND (t.tgtype & " + triggerBits + ") = " + triggerBits + ")"

// relation is the quoted name of the table of a key.
func relation(key storekit.PostgresKey) string {
	if key.Schema != "" {
		return pgx.Identifier{key.Schema, key.Table}.Sanitize()
	}

	return pgx.Identifier{key.Table}.Sanitize()
}

// capabilityKey is the name the capability of a table is kept under.
func capabilityKey(key storekit.PostgresKey) string { return relation(key) }

// entry is the capability of a table and the elapsed mark of the probe that found it.
type entry struct {
	at  time.Duration
	cap capability
}

// capabilityOf tells what the table of the key offers. It asks the catalog once: a capability that is ready stays until
// a delta fails; one that is not is asked again after the backstop interval, so that a column added later is found
// without a statement that fails at every pass.
func (s *Store) capabilityOf(ctx context.Context, key storekit.PostgresKey) (capability, error) {
	name := capabilityKey(key)

	s.mu.Lock()
	held, ok := s.caps[name]
	s.mu.Unlock()

	if ok && (held.cap == capReady || s.elapsed()-held.at < s.backstop && held.cap != capNoTable) {
		return held.cap, nil
	}

	found, err := s.probe(ctx, key)
	if err != nil {
		return 0, err
	}

	s.remember(ctx, key, found)

	return found, nil
}

// remember keeps the capability of a table and logs a change of it. A missing table is not kept: the read says so.
func (s *Store) remember(ctx context.Context, key storekit.PostgresKey, found capability) {
	if found == capNoTable {
		return
	}

	name := capabilityKey(key)

	s.mu.Lock()
	before, had := s.caps[name]
	s.caps[name] = entry{cap: found, at: s.elapsed()}
	s.mu.Unlock()

	if had && before.cap == found {
		return
	}

	s.logCapability(ctx, key, found)
}

// probe reads the catalog for the table of the key.
func (s *Store) probe(ctx context.Context, key storekit.PostgresKey) (capability, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var exists, hasColumn, hasTrigger bool

	err := s.pool.QueryRow(ctx, probeSQL, relation(key)).Scan(&exists, &hasColumn, &hasTrigger)
	if err != nil {
		return 0, s.failure(ctx, key, err)
	}

	switch {
	case !exists:
		return capNoTable, nil
	case !hasColumn:
		return capNoColumn, nil
	case !hasTrigger:
		return capNoTrigger, nil
	default:
		return capReady, nil
	}
}

// snapshotSQL is the statement of an incremental read: ONE statement, so the count of the rows of the file, the rows
// changed since the mark and the clock of the server are one snapshot and agree. $1 is the size limit, the flag set (if
// the key has one) the next parameter, and the mark (for a delta) the last. A config that is over the limit is
// answered as NULL and a flag that tells so, as in the plain statement.
//
// The count is of the rows that have a name (count(name)); for a key without a flag set the same name can be in two
// flag sets, so it counts the names. A LEFT JOIN gives one row even when no row changed, which carries the count and
// the clock; the column present tells a row of the delta from that one.
func (s *Store) snapshotSQL(key storekit.PostgresKey, delta bool, since time.Time, limit int64) (string, []any) {
	name := pgx.Identifier{s.columns.FlagName}.Sanitize()
	config := pgx.Identifier{s.columns.Config}.Sanitize()
	updated := pgx.Identifier{UpdatedColumn}.Sanitize()
	size := "octet_length(" + config + "::text) > $1::bigint"
	args := []any{limit}
	counted := "count(DISTINCT " + name + ")"
	where, changed := "", ""

	if key.Flagset != "" {
		counted = "count(" + name + ")"
		where = " WHERE " + pgx.Identifier{s.columns.Flagset}.Sanitize() + " = $2"
		args = append(args, key.Flagset)
	}

	changed = where

	if delta {
		clause := updated + " >= $" + strconv.Itoa(len(args)+1)
		args = append(args, since)

		if where == "" {
			changed = " WHERE " + clause
		} else {
			changed = where + " AND " + clause
		}
	}

	sql := "WITH s AS (SELECT " + counted + " AS n FROM " + relation(key) + where + "), " +
		"d AS (SELECT " + name + " AS c_name, CASE WHEN " + size + " THEN NULL ELSE " + config + " END AS c_config, " +
		size + " AS c_over, floor(extract(epoch FROM " + updated + ") * 1000)::bigint AS c_upd, true AS c_present FROM " +
		relation(key) + changed + ") " +
		"SELECT s.n, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, d.c_present, d.c_name, d.c_config, " +
		"d.c_over, d.c_upd FROM s LEFT JOIN d ON true"

	return sql, args
}

// snapshot reads the rows of the file (all of them, or those changed since the time) with the count and the clock of
// the server, in one statement.
func (s *Store) snapshot(
	ctx context.Context, key storekit.PostgresKey, limit int64, delta bool, since time.Time,
) (*harvest, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sql, args := s.snapshotSQL(key, delta, since, limit)

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, s.quiet(ctx, err)
	}

	defer rows.Close()

	got := newHarvest()

	for rows.Next() {
		var (
			count   int64
			now     int64
			present *bool
			one     row
			over    *bool
			updated *int64
		)

		err = rows.Scan(&count, &now, &present, &one.name, &one.config, &over, &updated)
		if err != nil {
			return nil, s.quiet(ctx, err)
		}

		got.count, got.now, got.counted = int(count), now, true

		if present == nil {
			continue
		}

		one.over = over != nil && *over

		if updated != nil {
			one.updated = *updated
		}

		err = got.add(one, limit)
		if err != nil {
			cancel() // before the deferred close, which would read the rest of the answer

			return nil, err
		}
	}

	err = rows.Err()
	if err != nil {
		return nil, s.quiet(ctx, err)
	}

	if !got.counted {
		return nil, &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	return got, nil
}

// quiet maps the error of a statement like [Store.failure] but logs nothing: the caller decides, for an undefined
// column, whether it is a column of the setting or the update column.
func (s *Store) quiet(ctx context.Context, err error) error {
	return classify(ctx, err)
}

// columnMissing tells an error of an undefined column.
func columnMissing(err error) bool { return errors.Is(err, ErrColumn) }
