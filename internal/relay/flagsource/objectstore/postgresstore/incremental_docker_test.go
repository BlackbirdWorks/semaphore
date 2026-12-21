//go:build docker

package postgresstore_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

const touchFunction = "semaphore_touch_updated_at"

// separateSQL lets the clock of the server pass 20 ms: it loops on clock_timestamp(), bounded by a counter, so that the
// update times written before and after differ by more than the overlap of the tests.
const separateSQL = `DO $$ DECLARE t0 timestamptz := clock_timestamp(); n bigint := 0; BEGIN
WHILE clock_timestamp() < t0 + interval '20 milliseconds' AND n < 1000000000 LOOP n := n + 1; END LOOP; END $$`

// get reads the file of the key and keeps nothing.
func fetch(t *testing.T, store *postgresstore.Store, key, etag string) (objectstore.Object, error) {
	t.Helper()

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// incrementalDDL is the migration of the package documentation for a table: the column, the trigger function, the
// trigger and the index. It can run again. The scenarios run in parallel, so each table has a function of its own;
// [sharedDDL] is the form of the documentation.
func incrementalDDL(name string) []string { return migration(name, touchFunction+"_"+name) }

// sharedDDL is the migration as the documentation gives it, with the one function that all tables share.
func sharedDDL(name string) []string { return migration(name, touchFunction) }

func migration(name, function string) []string {
	return []string{
		`ALTER TABLE ` + name + ` ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT clock_timestamp()`,
		`CREATE OR REPLACE FUNCTION ` + function + `() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.updated_at := clock_timestamp(); RETURN NEW; END $$`,
		`DROP TRIGGER IF EXISTS ` + name + `_touch ON ` + name,
		`CREATE TRIGGER ` + name + `_touch BEFORE INSERT OR UPDATE ON ` + name +
			` FOR EACH ROW EXECUTE FUNCTION ` + function + `()`,
		`CREATE INDEX IF NOT EXISTS ` + name + `_changed ON ` + name + ` (flagset, updated_at)`,
	}
}

// incrementalStore is a store on the table, with the elapsed source in the hands of the test, and an overlap of one
// millisecond so that a test can leave the window with the time the server takes.
func incrementalStore(t *testing.T, server *realPostgres, clk *deltaEnv) *postgresstore.Store {
	t.Helper()

	return storeOn(t, userURI(server.host, rootUser, rootPassword()), func(cfg *postgresstore.Config) {
		cfg.Timing = deltaset.Config{Elapsed: clk.now, Overlap: time.Millisecond}
	})
}

func scenarioIncrementalReads(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_reads"

	server.exec(t, goffTable(name))
	server.exec(t, incrementalDDL(name)...)
	server.exec(t, `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('a','one','{"v":"1"}'),
('b','one','{"v":"1"}'),('c','one','{"v":"1"}'),('z','two','{"v":"other"}')`)

	clk := &deltaEnv{}
	store := incrementalStore(t, server, clk)
	key := name + "/one.json"

	first, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"1"},"b":{"v":"1"},"c":{"v":"1"}}`, string(first.Bytes))
	assert.False(t, first.Modified.IsZero(), "the newest update time of the rows")

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: first.ETag, Limit: limit})
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// an update, an insert and a row of another flag set
	server.exec(t, separateSQL)

	server.exec(t, `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'a'`,
		`INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('d','one','{"v":"1"}')`,
		`UPDATE `+name+` SET config = '{"v":"other2"}' WHERE flag_name = 'z'`)

	second, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: first.ETag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"},"b":{"v":"1"},"c":{"v":"1"},"d":{"v":"1"}}`, string(second.Bytes))

	// a delete is found by the count
	server.exec(t, `DELETE FROM `+name+` WHERE flag_name = 'b'`)

	third, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: second.ETag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"},"c":{"v":"1"},"d":{"v":"1"}}`, string(third.Bytes))

	// a delete and an insert in one interval: the count stays, the keys do not
	server.exec(t, `DELETE FROM `+name+` WHERE flag_name = 'c'`,
		`INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('e','one','{"v":"1"}')`)

	fourth, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: third.ETag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"},"d":{"v":"1"},"e":{"v":"1"}}`, string(fourth.Bytes))

	all := store.Stats()
	require.Len(t, all, 1)
	assert.Equal(t, 3, all[0].Stats.FullPasses, "the first read and the two counts that disagreed")
	assert.Equal(t, 2, all[0].Stats.DeltaPasses, "the unchanged pass and the pass of the update")
	assert.Equal(t, 2, all[0].Stats.CountMismatches)
	assert.True(t, all[0].Stats.StoreNowSupplied)
	assert.False(t, all[0].Stats.DeltaUnavailable)
}

func scenarioIncrementalOldTable(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_old"

	server.exec(t, goffTable(name), `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('a','one','{"v":"1"}')`)

	logger, logs := capturedLogger()
	clk := &deltaEnv{}
	store := storeOn(t, userURI(server.host, rootUser, rootPassword()), func(cfg *postgresstore.Config) {
		cfg.Logger = logger
		cfg.Timing = deltaset.Config{Elapsed: clk.now}
	})

	for range 3 {
		got, err := store.Get(t.Context(), objectstore.GetRequest{Key: name + "/one.json", Limit: limit})
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.Bytes))
	}

	assert.Contains(t, logs.String(), "no timestamptz column updated_at")
	assert.NotContains(t, logs.String(), `"level":"ERROR"`)
	assert.NotContains(t, logs.String(), `"level":"WARN"`)
	assert.True(t, store.Stats()[0].Stats.DeltaUnavailable)

	// the column and the trigger are added: found at the backstop interval
	server.exec(t, incrementalDDL(name)...)
	clk.advance(backstop)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: name + "/one.json", Limit: limit})
	require.NoError(t, err)

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: name + "/one.json", Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.Bytes))
	assert.Contains(t, logs.String(), "reads only the rows changed")
	assert.False(t, store.Stats()[0].Stats.DeltaUnavailable)
	assert.Equal(t, 1, store.Stats()[0].Stats.DeltaPasses)
}

// A writer transaction that stays open while another commits later rows: the row it wrote is stamped before the sync
// mark moves past it. An insert is found by the count at the next pass after the commit; an update is found by the
// backstop
// full read. This is the bound that the package documentation states.
func scenarioIncrementalLongTransaction(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_long"

	server.exec(t, goffTable(name))
	server.exec(t, incrementalDDL(name)...)
	server.exec(t, `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('x','one','{"v":"1"}'),
('y','one','{"v":"1"}')`)

	clk := &deltaEnv{}
	store := incrementalStore(t, server, clk)
	key := name + "/one.json"

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: limit})
	require.NoError(t, err)

	etag := got.ETag

	writer, err := server.admin.Begin(t.Context())
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = writer.Rollback(context.Background()) })

	_, err = writer.Exec(t.Context(), `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'x'`)
	require.NoError(t, err)
	_, err = writer.Exec(
		t.Context(),
		`INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('n','one','{"v":"1"}')`,
	)
	require.NoError(t, err)

	// the server clock moves past the overlap while the transaction is open, and another writer commits
	server.exec(t, separateSQL)

	server.exec(t, `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'y'`)

	got, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"1"},"y":{"v":"2"}}`, string(got.Bytes), "the open transaction is not seen")

	etag = got.ETag

	require.NoError(t, writer.Commit(t.Context()))

	// the insert is found by the count: one full read at the next pass; the update of x is stamped before the mark
	got, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"n":{"v":"1"},"x":{"v":"2"},"y":{"v":"2"}}`, string(got.Bytes),
		"the full read that the count asked for brings in the insert and the update with it")
	assert.Equal(t, 1, store.Stats()[0].Stats.CountMismatches)
}

// The update alone, with no insert to move the count, is the case the count cannot see: the backstop finds it.
func scenarioIncrementalLongUpdate(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_long_update"

	server.exec(t, goffTable(name))
	server.exec(t, incrementalDDL(name)...)
	server.exec(t, `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('x','one','{"v":"1"}'),
('y','one','{"v":"1"}')`)

	clk := &deltaEnv{}
	store := incrementalStore(t, server, clk)
	key := name + "/one.json"

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: limit})
	require.NoError(t, err)

	etag := got.ETag

	writer, err := server.admin.Begin(t.Context())
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = writer.Rollback(context.Background()) })

	_, err = writer.Exec(t.Context(), `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'x'`)
	require.NoError(t, err)
	server.exec(t, separateSQL)

	server.exec(t, `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'y'`)

	got, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.NoError(t, err)

	etag = got.ETag

	require.NoError(t, writer.Commit(t.Context()))

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.ErrorIs(t, err, objectstore.ErrNotModified,
		"the limit: an update committed after the mark passed its stamp is not in a delta")

	clk.advance(backstop)

	got, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{"v":"2"}}`, string(got.Bytes), "the backstop full read finds it")
}

// stampedTable is a table with the column and the trigger and the rows x and y of one flag set, and a store on it that
// logs, with the elapsed source in the hands of the test and the default overlap.
func stampedTable(t *testing.T, server *realPostgres, name string) (*postgresstore.Store, *deltaEnv, *lockedBuffer) {
	t.Helper()

	server.exec(t, goffTable(name))
	server.exec(t, incrementalDDL(name)...)
	server.exec(t, `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('x','one','{"v":"1"}')`,
		separateSQL,
		`INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('y','one','{"v":"1"}')`,
		separateSQL)

	logger, logs := capturedLogger()
	clk := &deltaEnv{}
	store := storeOn(t, userURI(server.host, rootUser, rootPassword()), func(cfg *postgresstore.Config) {
		cfg.Timing = deltaset.Config{Elapsed: clk.now, Overlap: time.Millisecond}
		cfg.Logger = logger
	})

	return store, clk, logs
}

func scenarioMigrationRunsTwice(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_twice"

	server.exec(t, goffTable(name), `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('a','one','{"v":"1"}')`)
	server.exec(t, sharedDDL(name)...)
	server.exec(t, sharedDDL(name)...)

	store := incrementalStore(t, server, &deltaEnv{})

	got, err := fetch(t, store, name+"/one.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.Bytes))
	assert.False(t, got.Modified.IsZero())
}

// A trigger that stops counting while the relay runs is found at the next catalog check, and the deltas come back when
// it counts again.
func scenarioTriggerChanges(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	tests := []struct {
		name    string
		spoil   string
		restore string
	}{
		{"inc_replica", `ALTER TABLE inc_replica ENABLE REPLICA TRIGGER inc_replica_touch`,
			`ALTER TABLE inc_replica ENABLE TRIGGER inc_replica_touch`},
		{"inc_dropped", `DROP TRIGGER inc_dropped_touch ON inc_dropped`,
			`CREATE TRIGGER inc_dropped_touch BEFORE INSERT OR UPDATE ON inc_dropped FOR EACH ROW ` +
				`EXECUTE FUNCTION semaphore_touch_updated_at_inc_dropped()`},
		{"inc_columns", `DROP TRIGGER inc_columns_touch ON inc_columns; CREATE TRIGGER inc_columns_touch ` +
			`BEFORE INSERT OR UPDATE OF config ON inc_columns FOR EACH ROW ` +
			`EXECUTE FUNCTION semaphore_touch_updated_at_inc_columns()`,
			`DROP TRIGGER inc_columns_touch ON inc_columns; CREATE TRIGGER inc_columns_touch ` +
				`BEFORE INSERT OR UPDATE ON inc_columns FOR EACH ROW ` +
				`EXECUTE FUNCTION semaphore_touch_updated_at_inc_columns()`},
		// a WHEN condition is not accepted: the probe asks for tgqual IS NULL
		{"inc_when", `DROP TRIGGER inc_when_touch ON inc_when; CREATE TRIGGER inc_when_touch ` +
			`BEFORE INSERT OR UPDATE ON inc_when FOR EACH ROW WHEN (NEW.config IS NOT NULL) ` +
			`EXECUTE FUNCTION semaphore_touch_updated_at_inc_when()`,
			`DROP TRIGGER inc_when_touch ON inc_when; CREATE TRIGGER inc_when_touch ` +
				`BEFORE INSERT OR UPDATE ON inc_when FOR EACH ROW ` +
				`EXECUTE FUNCTION semaphore_touch_updated_at_inc_when()`},
	}

	for _, tcase := range tests {
		store, clk, logs := stampedTable(t, server, tcase.name)
		key := tcase.name + "/one.json"

		got, err := fetch(t, store, key, "")
		require.NoError(t, err, tcase.name)

		server.exec(t, tcase.spoil)
		clk.advance(backstop)
		server.exec(t, `UPDATE `+tcase.name+` SET config = '{"v":"2"}' WHERE flag_name = 'x'`)

		got, err = fetch(t, store, key, got.ETag)
		require.NoError(t, err, tcase.name)
		assert.JSONEq(t, `{"x":{"v":"2"},"y":{"v":"1"}}`, string(got.Bytes), tcase.name)
		assert.True(t, hasLine(logs, "WARN", "BEFORE INSERT OR UPDATE row trigger"), tcase.name)
		assert.True(t, store.Stats()[0].Stats.DeltaUnavailable, tcase.name)

		server.exec(t, tcase.restore)
		clk.advance(backstop)

		got, err = fetch(t, store, key, got.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified, tcase.name)

		server.exec(t, `UPDATE `+tcase.name+` SET config = '{"v":"3"}' WHERE flag_name = 'x'`)

		got, err = fetch(t, store, key, got.ETag)
		require.NoError(t, err, tcase.name)
		assert.JSONEq(t, `{"x":{"v":"3"},"y":{"v":"1"}}`, string(got.Bytes), tcase.name)
		assert.False(t, store.Stats()[0].Stats.DeltaUnavailable, tcase.name)
	}
}

// A trigger that stamps a new row and no update keeps the old stamp: the update is found at the backstop full read,
// which says so once, and from then on every pass reads in full.
func scenarioTriggerStampsOnlyInserts(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_insert_only"

	store, clk, logs := stampedTable(t, server, name)
	key := name + "/one.json"

	server.exec(t, `CREATE OR REPLACE FUNCTION semaphore_touch_updated_at_inc_insert_only()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
IF TG_OP = 'INSERT' THEN NEW.updated_at := clock_timestamp(); ELSE NEW.updated_at := OLD.updated_at; END IF;
RETURN NEW;
END $$`)

	got, err := fetch(t, store, key, "")
	require.NoError(t, err)

	server.exec(t, `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'x'`)

	_, err = fetch(t, store, key, got.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the delta cannot see it")

	clk.advance(backstop)

	got, err = fetch(t, store, key, got.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{"v":"1"}}`, string(got.Bytes))
	assert.Equal(t, 1, countLines(logs, "WARN", "did not change with its content"))
	assert.NotContains(t, logs.String(), `"v"`, "no row content in the log")

	server.exec(t, `UPDATE `+name+` SET config = '{"v":"3"}' WHERE flag_name = 'x'`)

	got, err = fetch(t, store, key, got.ETag)
	require.NoError(t, err, "every pass reads in full now")
	assert.JSONEq(t, `{"x":{"v":"3"},"y":{"v":"1"}}`, string(got.Bytes))
	assert.True(t, store.Stats()[0].Stats.DeltaUnavailable)
}

// An update time that is infinity, -infinity or NULL (a column added without a default) does not fail the statement:
// the row has no update time, every pass reads in full and one WARN says so.
func scenarioOddStamps(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	tests := []struct {
		name  string
		spoil string
	}{
		{"inc_infinity", `UPDATE inc_infinity SET updated_at = 'infinity' WHERE flag_name = 'x'`},
		{"inc_minus_infinity", `UPDATE inc_minus_infinity SET updated_at = '-infinity' WHERE flag_name = 'x'`},
		{"inc_null", `UPDATE inc_null SET updated_at = NULL WHERE flag_name = 'x'`},
	}

	for _, tcase := range tests {
		store, _, logs := stampedTable(t, server, tcase.name)
		key := tcase.name + "/one.json"

		server.exec(t, `ALTER TABLE `+tcase.name+` DISABLE TRIGGER USER`)
		server.exec(t, `ALTER TABLE `+tcase.name+` ALTER COLUMN updated_at DROP NOT NULL`, tcase.spoil,
			`ALTER TABLE `+tcase.name+` ENABLE TRIGGER USER`)

		for range 3 {
			got, err := fetch(t, store, key, "")
			require.NoError(t, err, tcase.name)
			assert.JSONEq(t, `{"x":{"v":"1"},"y":{"v":"1"}}`, string(got.Bytes), tcase.name)
		}

		assert.Equal(t, 1, countLines(logs, "WARN", "without an update time"), tcase.name)
		assert.Equal(t, 3, store.Stats()[0].Stats.FullPasses, tcase.name)
		assert.False(t, hasLine(logs, "ERROR", ""), tcase.name)
	}
}

// A held row that changes and is stamped with infinity is in the window of the delta and answered without a stamp: the
// whole file is read, so the new definition is served.
func scenarioHeldRowStampedInfinity(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_held_infinity"

	store, _, _ := stampedTable(t, server, name)
	key := name + "/one.json"

	got, err := fetch(t, store, key, "")
	require.NoError(t, err)

	server.exec(t, `ALTER TABLE `+name+` DISABLE TRIGGER USER`)
	server.exec(t, `ALTER TABLE `+name+` ALTER COLUMN updated_at DROP NOT NULL`,
		`UPDATE `+name+` SET config = '{"v":"2"}', updated_at = 'infinity' WHERE flag_name = 'x'`,
		`ALTER TABLE `+name+` ENABLE TRIGGER USER`)

	got, err = fetch(t, store, key, got.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{"v":"1"}}`, string(got.Bytes))
}

// A held row changed to -infinity or NULL (a write that bypasses the trigger) is not matched by the delta: the backstop
// full read serves it, as the package documentation says.
func scenarioHeldRowStampedMinusInfinity(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_held_minus"

	store, clk, _ := stampedTable(t, server, name)
	key := name + "/one.json"

	got, err := fetch(t, store, key, "")
	require.NoError(t, err)

	server.exec(t, `ALTER TABLE `+name+` DISABLE TRIGGER USER`)
	server.exec(t, `ALTER TABLE `+name+` ALTER COLUMN updated_at DROP NOT NULL`,
		`UPDATE `+name+` SET config = '{"v":"2"}', updated_at = '-infinity' WHERE flag_name = 'x'`,
		`ALTER TABLE `+name+` ENABLE TRIGGER USER`)

	_, err = fetch(t, store, key, got.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the delta does not match the row")

	clk.advance(10 * time.Minute)

	got, err = fetch(t, store, key, got.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{"v":"1"}}`, string(got.Bytes), "the backstop full read")
}

// A row whose config is no JSON object, found at the first read, does not make the count disagree.
func scenarioUnreadableAtColdStart(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_unreadable"

	store, _, logs := stampedTable(t, server, name)
	key := name + "/one.json"

	server.exec(t, `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('bad','one','[1]')`)

	got, err := fetch(t, store, key, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"1"},"y":{"v":"1"}}`, string(got.Bytes))

	stats := store.Stats()[0].Stats
	assert.False(t, stats.Unreconciled)
	assert.Zero(t, stats.CountOffset)
	assert.False(t, hasLine(logs, "WARN", "count of rows"))

	server.exec(t, `UPDATE `+name+` SET config = '{"v":"1"}' WHERE flag_name = 'bad'`)

	got, err = fetch(t, store, key, got.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"bad":{"v":"1"},"x":{"v":"1"},"y":{"v":"1"}}`, string(got.Bytes))
	assert.Zero(t, store.Stats()[0].Stats.CountMismatches)
}

// A row stamped exactly at the mark less the overlap is read by the delta, with the default overlap of two minutes.
func scenarioRowAtTheBound(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_bound"

	server.exec(t, goffTable(name))
	server.exec(t, incrementalDDL(name)...)
	server.exec(t, `ALTER TABLE `+name+` DISABLE TRIGGER USER`,
		`INSERT INTO `+name+` (flag_name, flagset, config, updated_at) VALUES `+
			`('x','one','{"v":"1"}','2024-01-01 00:00:00+00'),('y','one','{"v":"1"}','2024-01-01 00:10:00+00')`,
		`ALTER TABLE `+name+` ENABLE TRIGGER USER`)

	clk := &deltaEnv{}
	store := storeOn(t, userURI(server.host, rootUser, rootPassword()), func(cfg *postgresstore.Config) {
		cfg.Timing = deltaset.Config{Elapsed: clk.now}
	})
	key := name + "/one.json"

	got, err := fetch(t, store, key, "")
	require.NoError(t, err)

	server.exec(t, `ALTER TABLE `+name+` DISABLE TRIGGER USER`)
	server.exec(
		t,
		`UPDATE `+name+` SET config = '{"v":"2"}', updated_at = '2024-01-01 00:08:00+00' WHERE flag_name = 'x'`,
	)

	got, err = fetch(t, store, key, got.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{"v":"1"}}`, string(got.Bytes))
	assert.Equal(t, 1, store.Stats()[0].Stats.DeltaPasses)
	assert.Equal(t, 1, store.Stats()[0].Stats.FullPasses)
}

func scenarioTablesNamedLikeTheAliases(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	// the names the statement gives its derived tables must not hide a table of that name
	for _, name := range []string{"s", "d", "r", "n"} {
		server.exec(t, goffTable(name))
		server.exec(t, incrementalDDL(name)...)
		server.exec(t, `INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('a','one','{"v":"1"}')`)

		clk := &deltaEnv{}
		store := incrementalStore(t, server, clk)

		for _, key := range []string{name + "/one.json", "public." + name + "/one.json", name + ".json"} {
			got, err := fetch(t, store, key, "")
			require.NoError(t, err, key)
			assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.Bytes), key)

			_, err = fetch(t, store, key, got.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified, key)
		}

		stats := store.Stats()
		for i := range stats {
			assert.Positive(t, stats[i].Stats.DeltaPasses, stats[i].Key)
		}
	}
}

func scenarioDuplicateNameWinnerDeleted(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	const name = "inc_dups"

	server.exec(t, goffTable(name))
	server.exec(t, incrementalDDL(name)...)
	server.exec(
		t,
		`INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('a','x','{"v":"1"}'),('a','y','{"v":"2"}')`,
	)

	clk := &deltaEnv{}
	store := incrementalStore(t, server, clk)
	key := name + ".json"

	got, err := fetch(t, store, key, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes), "the definition that sorts last")

	server.exec(t, separateSQL, `DELETE FROM `+name+` WHERE flagset = 'y'`)

	got, err = fetch(t, store, key, got.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.Bytes), "the surviving row")
	assert.Zero(t, store.Stats()[0].Stats.DeltaPasses)

	_, err = fetch(t, store, key, got.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 1, store.Stats()[0].Stats.DeltaPasses, "deltas again with one row for each name")
}

func TestPostgresStore_Incremental_RealServer(t *testing.T) {
	t.Parallel()

	server := startPostgres(t)

	scenarios := []struct {
		run  func(t *testing.T, server *realPostgres, reader string)
		name string
	}{
		{
			name: "a table with the column and the trigger is read by deltas, deletes by the count",
			run:  scenarioIncrementalReads,
		},
		{
			name: "a table of GO Feature Flag works as before, and finds the column when it comes",
			run:  scenarioIncrementalOldTable,
		},
		{name: "a long writer transaction: an insert is found by the count", run: scenarioIncrementalLongTransaction},
		{name: "a long writer transaction: an update is found by the backstop", run: scenarioIncrementalLongUpdate},
		{name: "the migration can run twice", run: scenarioMigrationRunsTwice},
		{name: "a trigger that changes while the relay runs is found, and found again", run: scenarioTriggerChanges},
		{name: "a trigger that stamps only inserts is found at the full read", run: scenarioTriggerStampsOnlyInserts},
		{name: "an update time of infinity or NULL does not fail the read", run: scenarioOddStamps},
		{name: "an unreadable row at the first read does not unsettle the count", run: scenarioUnreadableAtColdStart},
		{name: "a row stamped at the bound is read", run: scenarioRowAtTheBound},
		{name: "a held row stamped with infinity is read in full", run: scenarioHeldRowStampedInfinity},
		{name: "a held row changed to -infinity is served at the backstop", run: scenarioHeldRowStampedMinusInfinity},
		{name: "tables named like the aliases of the statement are read", run: scenarioTablesNamedLikeTheAliases},
		{name: "the deleted winner of a duplicate flag name is found", run: scenarioDuplicateNameWinnerDeleted},
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			scenario.run(t, server, "")
		})
	}
}
