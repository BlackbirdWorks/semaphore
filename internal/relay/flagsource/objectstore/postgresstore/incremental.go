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
	// capNoTrigger: the table has the column but no trigger that fires in normal operation for every insert and update,
	// so nothing keeps the column current.
	capNoTrigger
	// capStandby: the table is ready, but the server is a hot standby: its update times come from the primary and lag
	// behind, so they cannot mark a sync.
	capStandby
)

// defaultBackstop is the interval of the full read when the setting gives none. It bounds what a delta cannot see: an
// update committed after a long writer transaction, a restore that brings back older update times, replica lag and a
// writer that does not keep the column current. The store read the whole table at every pass before the column, so
// this is a large saving still.
const defaultBackstop = 10 * time.Minute

// triggerBits is the tgtype of a trigger that fires for each row (1), before (2), on insert (4) and on update (16).
const triggerBits = "23"

// probeSQL asks the catalog about the table named by $1 (a quoted, qualified name): does it exist, has it a timestamptz
// column updated_at, has it a BEFORE INSERT OR UPDATE row trigger that fires in normal operation for every update (it
// is enabled for the origin role, 'O' or 'A', not only for replicas; it has no column list, so it is not UPDATE OF; it
// has no WHEN condition), and is the server a hot standby. Every role may read the catalog.
const probeSQL = "SELECT to_regclass($1) IS NOT NULL, " +
	"EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid = to_regclass($1) " +
	"AND a.attname = '" + UpdatedColumn + "' AND a.atttypid = 'pg_catalog.timestamptz'::regtype " +
	"AND a.attnum > 0 AND NOT a.attisdropped), " +
	"EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = to_regclass($1) AND NOT t.tgisinternal " +
	"AND t.tgenabled IN ('O', 'A') AND t.tgattr::text = '' AND t.tgqual IS NULL " +
	"AND (t.tgtype & " + triggerBits + ") = " + triggerBits + "), " +
	"pg_catalog.pg_is_in_recovery()"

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
	at    time.Duration
	asked time.Duration
	cap   capability
}

// capabilityOf tells what the table of the key offers. It asks the catalog at first use and again at every backstop
// interval, whatever it found: a column or a trigger added later is found without a statement that fails at every
// pass, a trigger that was dropped, disabled or changed is found, and so is a promotion of a standby. A missing table
// is asked about once per interval too, so that a pass costs one statement as before. A probe that fails (a connection
// error, a timeout) keeps the held answer for one more interval; a probe that answers "not ready" demotes.
func (s *Store) capabilityOf(ctx context.Context, key storekit.PostgresKey) (capability, error) {
	name := capabilityKey(key)

	s.mu.Lock()
	held, ok := s.caps[name]
	s.mu.Unlock()

	if ok && s.elapsed()-held.at < s.backstop {
		return held.cap, nil
	}

	started := s.elapsed()

	found, err := s.probe(ctx, key)
	if err != nil {
		if ok && ctx.Err() == nil {
			// a probe that failed does not fail the pass: the held answer stands for this interval, and the catalog is
			// asked again at the next one. A probe of another file that answered meanwhile is newer than the answer held
			// here: it stays.
			s.mu.Lock()
			defer s.mu.Unlock()

			if now := s.caps[name]; now != held {
				return now.cap, nil
			}

			s.caps[name] = entry{cap: held.cap, at: s.elapsed(), asked: held.asked}

			return held.cap, nil
		}

		return 0, err
	}

	s.remember(ctx, key, found, started)

	return found, nil
}

// remember keeps the capability of a table and logs a change of it. started is the elapsed mark at which the catalog
// was asked: an answer older than the one held (another file of the table asked the catalog later and answered
// first) does not replace it.
func (s *Store) remember(ctx context.Context, key storekit.PostgresKey, found capability, started time.Duration) {
	name := capabilityKey(key)

	s.mu.Lock()
	before, had := s.caps[name]

	if had && before.asked > started {
		s.mu.Unlock()

		return
	}

	s.caps[name] = entry{cap: found, at: s.elapsed(), asked: started}
	s.mu.Unlock()

	if had && before.cap == found {
		return
	}

	logCapability(ctx, key, before.cap, found)
}

// probe reads the catalog for the table of the key.
func (s *Store) probe(ctx context.Context, key storekit.PostgresKey) (capability, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var exists, hasColumn, hasTrigger, standby bool

	err := s.pool.QueryRow(ctx, probeSQL, relation(key)).Scan(&exists, &hasColumn, &hasTrigger, &standby)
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
	case standby:
		return capStandby, nil
	default:
		return capReady, nil
	}
}

// snapshotSQL is the statement of an incremental read: ONE statement, so the count of the rows of the file, the rows
// changed since the mark and the clock of the server are one snapshot and agree. $1 is the size limit, the flag set (if
// the key has one) the next parameter, and the mark (for a delta) the last. A config that is over the limit is
// answered as NULL and a flag that tells so, as in the plain statement.
//
// The count is of the distinct names of the rows (a row without a name is no flag; the same name in two rows is one
// flag, as in the file). An update time that is not finite (infinity) is answered as NULL: the row has no update time,
// which the set handles (every pass reads the whole file, one WARN), and the statement does not fail. A LEFT JOIN
// gives one row even when no row changed, which carries the count and the clock; the column present tells a row of the
// delta from that one. The statement also counts the rows with a name (r): more rows than names means that a flag name
// has several rows, and the read of such a file is in full (see [Store.delta]).
func (s *Store) snapshotSQL(key storekit.PostgresKey, delta bool, since time.Time, limit int64) (string, []any) {
	name := pgx.Identifier{s.columns.FlagName}.Sanitize()
	config := pgx.Identifier{s.columns.Config}.Sanitize()
	updated := pgx.Identifier{UpdatedColumn}.Sanitize()
	size := "octet_length(" + config + "::text) > $1::bigint"
	args := []any{limit}
	counted := "count(DISTINCT " + name + ")"
	where := ""

	if key.Flagset != "" {
		where = " WHERE " + pgx.Identifier{s.columns.Flagset}.Sanitize() + " = $2"
		args = append(args, key.Flagset)
	}

	changed := where

	if delta {
		clause := updated + " >= $" + strconv.Itoa(len(args)+1)
		args = append(args, since)

		if where == "" {
			changed = " WHERE " + clause
		} else {
			changed = where + " AND " + clause
		}
	}

	// derived tables, not CTEs: a CTE name would hide a table of that name in the FROM of the next one
	sql := "SELECT s.n, s.r, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, " +
		"pg_catalog.pg_is_in_recovery(), d.c_present, d.c_name, " +
		"d.c_config, d.c_over, d.c_upd FROM (SELECT " + counted + " AS n, count(" + name + ") AS r FROM " +
		relation(key) + where + ") s LEFT JOIN (SELECT " + name + " AS c_name, CASE WHEN " + size +
		" THEN NULL ELSE " + config + " END AS c_config, " + size + " AS c_over, CASE WHEN isfinite(" + updated +
		") THEN floor(extract(epoch FROM " + updated + ") * 1000)::bigint END AS c_upd, true AS c_present FROM " +
		relation(key) + changed + ") d ON true"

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
		return nil, quiet(ctx, err)
	}

	defer rows.Close()

	got := newHarvest()

	for rows.Next() {
		var (
			count   int64
			named   int64
			now     int64
			standby bool
			present *bool
			one     row
			over    *bool
			updated *int64
		)

		err = rows.Scan(&count, &named, &now, &standby, &present, &one.name, &one.config, &over, &updated)
		if err != nil {
			return nil, quiet(ctx, err)
		}

		got.count, got.distinct, got.named, got.now, got.counted = int(count), int(count), int(named), now, true
		got.standby = standby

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
		return nil, quiet(ctx, err)
	}

	if !got.counted {
		return nil, &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	return got, nil
}

// quiet maps the error of a statement like [Store.failure] but logs nothing: the caller decides, for an undefined
// column, whether it is a column of the setting or the update column.
func quiet(ctx context.Context, err error) error {
	return classify(ctx, err)
}

// columnMissing tells an error of an undefined column.
func columnMissing(err error) bool { return errors.Is(err, ErrColumn) }
