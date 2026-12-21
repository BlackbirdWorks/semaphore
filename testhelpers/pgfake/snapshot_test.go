package pgfake_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

const (
	probeSQL = `SELECT to_regclass($1) IS NOT NULL, EXISTS (SELECT 1 FROM x), EXISTS (SELECT 1 FROM y), ` +
		`pg_is_in_recovery()`

	fullSQL = `SELECT s.n, s.r, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, ` +
		`pg_catalog.pg_is_in_recovery(), d.c_present, d.c_name, ` +
		`d.c_config, d.c_over, d.c_upd FROM (SELECT count(DISTINCT "flag_name") AS n, count("flag_name") AS r ` +
		`FROM "flags" WHERE "flagset" = $2) s LEFT JOIN (SELECT "flag_name" AS c_name, CASE WHEN ` +
		`octet_length("config"::text) > $1::bigint THEN NULL ELSE "config" END AS c_config, ` +
		`octet_length("config"::text) > $1::bigint AS c_over, CASE WHEN isfinite("updated_at") THEN ` +
		`floor(extract(epoch FROM "updated_at") * 1000)::bigint END AS c_upd, true AS c_present FROM "flags" ` +
		`WHERE "flagset" = $2) d ON true`

	deltaSQL = `SELECT s.n, s.r, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, ` +
		`pg_catalog.pg_is_in_recovery(), d.c_present, d.c_name, ` +
		`d.c_config, d.c_over, d.c_upd FROM (SELECT count(DISTINCT "flag_name") AS n, count("flag_name") AS r ` +
		`FROM "flags") s LEFT JOIN (SELECT "flag_name" AS c_name, CASE WHEN octet_length("config"::text) > $1::bigint ` +
		`THEN NULL ELSE "config" END AS c_config, octet_length("config"::text) > $1::bigint AS c_over, ` +
		`CASE WHEN isfinite("updated_at") THEN floor(extract(epoch FROM "updated_at") * 1000)::bigint END AS c_upd, ` +
		`true AS c_present FROM "flags" WHERE "updated_at" >= $2) d ON true`
)

// snapshotRow is the answer of the statement of an incremental read.
type snapshotRow struct {
	present *bool
	name    *string
	config  *string
	over    *bool
	updated *int64
	count   int64
	named   int64
	now     int64
	standby bool
}

func snapshotOf(t *testing.T, conn *pgx.Conn, sql string, args ...any) []snapshotRow {
	t.Helper()

	rows, err := conn.Query(t.Context(), sql, args...)
	require.NoError(t, err)

	defer rows.Close()

	var out []snapshotRow

	for rows.Next() {
		var one snapshotRow

		require.NoError(
			t,
			rows.Scan(
				&one.count,
				&one.named,
				&one.now,
				&one.standby,
				&one.present,
				&one.name,
				&one.config,
				&one.over,
				&one.updated,
			),
		)

		out = append(out, one)
	}

	require.NoError(t, rows.Err())

	return out
}

func TestServer_Probe(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Set("", "plain")
	srv.Set("", "column")
	srv.Set("", "trigger")
	srv.Set("app", "scoped")
	srv.SetStamping("", "column", pgfake.StampColumn)
	srv.SetStamping("", "trigger", pgfake.StampTrigger)
	srv.SetStamping("app", "scoped", pgfake.StampTrigger)
	srv.SetStamping("", "absent", pgfake.StampTrigger)
	srv.Set("", "replica")
	srv.Set("", "columns")
	srv.Set("", "when")
	srv.SetStamping("", "replica", pgfake.StampReplicaTrigger)
	srv.SetStamping("", "columns", pgfake.StampColumnListTrigger)
	srv.SetStamping("", "when", pgfake.StampWhenTrigger)

	conn, err := connect(t.Context(), t, srv.URI("u", "p"), pgx.QueryExecModeExec)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close(t.Context()) })

	tests := []struct {
		name        string
		relation    string
		wantExists  bool
		wantColumn  bool
		wantTrigger bool
		wantStandby bool
	}{
		{name: "no column", relation: `"plain"`, wantExists: true},
		{name: "the column only", relation: `"column"`, wantExists: true, wantColumn: true},
		{
			name:        "the column and the trigger",
			relation:    `"trigger"`,
			wantExists:  true,
			wantColumn:  true,
			wantTrigger: true,
		},
		{
			name:        "a table of a schema",
			relation:    `"app"."scoped"`,
			wantExists:  true,
			wantColumn:  true,
			wantTrigger: true,
		},
		{name: "a table that is not there", relation: `"absent"`},
		{name: "a trigger for the replica role only", relation: `"replica"`, wantExists: true, wantColumn: true},
		{name: "a trigger with a column list", relation: `"columns"`, wantExists: true, wantColumn: true},
		{name: "a trigger with a WHEN condition", relation: `"when"`, wantExists: true, wantColumn: true},
		{
			name:        "a standby",
			relation:    `"trigger"`,
			wantExists:  true,
			wantColumn:  true,
			wantTrigger: true,
			wantStandby: true,
		},
	}

	for _, tcase := range tests {
		var exists, column, trigger, standby bool

		srv.SetStandby(tcase.wantStandby)

		require.NoError(
			t,
			conn.QueryRow(t.Context(), probeSQL, tcase.relation).Scan(&exists, &column, &trigger, &standby),
			tcase.name,
		)
		assert.Equal(t, tcase.wantStandby, standby, tcase.name)
		assert.Equal(t, tcase.wantExists, exists, tcase.name)
		assert.Equal(t, tcase.wantColumn, column, tcase.name)
		assert.Equal(t, tcase.wantTrigger, trigger, tcase.name)
	}

	assert.Len(t, srv.Probes(), len(tests))
	assert.Empty(t, srv.Statements(), "the probes are not statements of a read")

	srv.Inject(pgfake.FaultPermission)

	var exists, column, trigger, standby bool

	require.Error(t, conn.QueryRow(t.Context(), probeSQL, `"plain"`).Scan(&exists, &column, &trigger, &standby))

	// a fault of the catalog only
	srv.Inject(pgfake.FaultNone)
	srv.InjectProbe(pgfake.FaultPermission)
	require.Error(t, conn.QueryRow(t.Context(), probeSQL, `"plain"`).Scan(&exists, &column, &trigger, &standby))

	srv.InjectProbe(pgfake.FaultNone)
	require.NoError(t, conn.QueryRow(t.Context(), probeSQL, `"plain"`).Scan(&exists, &column, &trigger, &standby))
}

func TestServer_Snapshot(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Set("", "flags",
		pgfake.JSON("a", `{"v":1}`).InFlagset("one").At(1000), pgfake.JSON("b", `{"v":2}`).InFlagset("one").At(5000),
		pgfake.JSON("c", `{"v":3}`).InFlagset("two").At(5000), pgfake.JSON("c", `{"v":4}`).InFlagset("one"))
	srv.SetClock(9000)

	conn, err := connect(t.Context(), t, srv.URI("u", "p"), pgx.QueryExecModeExec)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close(t.Context()) })

	rows, err := conn.Query(t.Context(), fullSQL, int64(100), "one")
	if err == nil {
		rows.Close()
		err = rows.Err()
	}

	require.Error(t, err, "a table without the column")

	srv.SetStamping("", "flags", pgfake.StampTrigger)

	full := snapshotOf(t, conn, fullSQL, int64(100), "one")
	require.Len(t, full, 3, "the rows of the flag set")
	assert.EqualValues(t, 3, full[0].count)
	assert.EqualValues(t, 9000, full[0].now)
	assert.False(t, full[0].standby)
	assert.Equal(t, "a", *full[0].name)
	assert.EqualValues(t, 1000, *full[0].updated)
	assert.Nil(t, full[2].updated, "a row with no update time")

	small := snapshotOf(t, conn, fullSQL, int64(3), "one")
	assert.True(t, *small[0].over, "a config over the limit is NULL and says so")
	assert.Nil(t, small[0].config)

	since := time.UnixMilli(5000).UTC()

	changed := snapshotOf(t, conn, deltaSQL, int64(100), since)
	require.Len(t, changed, 2, "the rows at or after the time, of every flag set")
	assert.EqualValues(t, 3, changed[0].count, "the names are counted, c once")
	assert.EqualValues(t, 4, changed[0].named, "the rows with a name, c twice")

	srv.SetStandby(true)
	assert.True(t, snapshotOf(t, conn, deltaSQL, int64(100), since)[0].standby, "every snapshot says it")
	srv.SetStandby(false)

	none := snapshotOf(t, conn, deltaSQL, int64(100), time.UnixMilli(9000).UTC())
	require.Len(t, none, 1, "one row carries the count when nothing changed")
	assert.Nil(t, none[0].present)
	assert.EqualValues(t, 3, none[0].count)

	srv.Remove("", "flags", "b", "one")
	srv.Upsert("", "flags", pgfake.JSON("d", "{}").InFlagset("one").At(7000))
	srv.Upsert("", "flags", pgfake.JSON("d", "{}").InFlagset("one").At(8000))
	srv.Upsert("nowhere", "flags", pgfake.JSON("x", "{}"))
	srv.Remove("nowhere", "flags", "x", "")

	changed = snapshotOf(t, conn, deltaSQL, int64(100), since)
	assert.Len(t, changed, 2, "c of the other flag set and d once")

	sent := srv.RowsSent()

	snapshotOf(t, conn, deltaSQL, int64(100), time.UnixMilli(99000).UTC())
	assert.Equal(t, sent, srv.RowsSent(), "the row that only carries the count is not a row of the table")
}
