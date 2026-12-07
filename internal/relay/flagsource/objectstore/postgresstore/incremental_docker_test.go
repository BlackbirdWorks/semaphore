//go:build docker

package postgresstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// incrementalDDL is the migration of the package documentation for a table: the column, the trigger function, the
// trigger and the index. The names of the function and the trigger carry the table, so that tables of one database do
// not share them.
func incrementalDDL(name string) []string {
	return []string{
		`ALTER TABLE ` + name + ` ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp()`,
		`CREATE FUNCTION ` + name + `_touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.updated_at := clock_timestamp(); RETURN NEW; END $$`,
		`CREATE TRIGGER ` + name + `_touch BEFORE INSERT OR UPDATE ON ` + name +
			` FOR EACH ROW EXECUTE FUNCTION ` + name + `_touch()`,
		`CREATE INDEX ` + name + `_changed ON ` + name + ` (flagset, updated_at)`,
	}
}

// incrementalStore is a store on the table, with the elapsed source in the hands of the test, and an overlap of one
// millisecond so that a test can leave the window with the time the server takes.
func incrementalStore(t *testing.T, server *realPostgres, clk *deltaEnv) *postgresstore.Store {
	t.Helper()

	return storeOn(t, userURI(server.host, rootUser, rootPassword), func(cfg *postgresstore.Config) {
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
	_, err = server.admin.Exec(t.Context(), `SELECT pg_sleep(0.01)`)
	require.NoError(t, err)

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
	store := storeOn(t, userURI(server.host, rootUser, rootPassword), func(cfg *postgresstore.Config) {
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
	clk.advance(deltaset.DefaultBackstopEvery)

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

	t.Cleanup(func() { _ = writer.Rollback(context.Background()) })

	_, err = writer.Exec(t.Context(), `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'x'`)
	require.NoError(t, err)
	_, err = writer.Exec(
		t.Context(),
		`INSERT INTO `+name+` (flag_name, flagset, config) VALUES ('n','one','{"v":"1"}')`,
	)
	require.NoError(t, err)

	// the server clock moves past the overlap while the transaction is open, and another writer commits
	_, err = server.admin.Exec(t.Context(), `SELECT pg_sleep(0.02)`)
	require.NoError(t, err)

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

	t.Cleanup(func() { _ = writer.Rollback(context.Background()) })

	_, err = writer.Exec(t.Context(), `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'x'`)
	require.NoError(t, err)
	_, err = server.admin.Exec(t.Context(), `SELECT pg_sleep(0.02)`)
	require.NoError(t, err)

	server.exec(t, `UPDATE `+name+` SET config = '{"v":"2"}' WHERE flag_name = 'y'`)

	got, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.NoError(t, err)

	etag = got.ETag

	require.NoError(t, writer.Commit(t.Context()))

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.ErrorIs(t, err, objectstore.ErrNotModified,
		"the limit: an update committed after the mark passed its stamp is not in a delta")

	clk.advance(deltaset.DefaultBackstopEvery)

	got, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":"2"},"y":{"v":"2"}}`, string(got.Bytes), "the backstop full read finds it")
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
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			scenario.run(t, server, "")
		})
	}
}
