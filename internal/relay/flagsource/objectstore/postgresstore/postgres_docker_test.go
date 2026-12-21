//go:build docker

package postgresstore_test

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/retriever/postgresqlretriever"
)

// The tests share one server (a container takes seconds to start); each scenario works in tables of its own, and the
// roles it needs have a name of their own.
func TestPostgresStore_RealServer(t *testing.T) {
	t.Parallel()

	server := startPostgres(t)

	reader := server.createRole(t, "reader", "reader-pw")

	scenarios := []struct {
		run  func(t *testing.T, server *realPostgres, reader string)
		name string
	}{
		{name: "a GOFF-shaped table loads, and is what the retriever of GO Feature Flag reads", run: scenarioGoff},
		{name: "a changed row gives a new ETag, an unchanged table is not modified", run: scenarioChanged},
		{
			name: "rows that are no flags are left out, a flag name in two rows is resolved by content",
			run:  scenarioBadRows,
		},
		{name: "a table of thousands of rows is read whole", run: scenarioManyRows},
		{name: "a table that is not there is not found, an empty one is the empty flag set", run: scenarioMissing},
		{name: "a flag set of a table, a schema, and custom columns", run: scenarioFlagsetSchemaColumns},
		{name: "a role that can only select one table reads it and no other", run: scenarioSelectOnly},
		{name: "a role that is revoked is denied at the next read, and back when it is granted", run: scenarioRevoked},
		{name: "a wrong password and an unknown user are denied", run: scenarioWrongLogin},
		{
			name: "names are quoted as identifiers: dashes, quotes, capitals, keywords and statements",
			run:  scenarioHostile,
		},
		{name: "a table that is dropped and made again", run: scenarioDropped},
		{name: "the size limit bounds what the server sends", run: scenarioLimit},
		{name: "the statements of a read have client spans that hold no row or secret", run: scenarioSpans},
		{name: "the client section reaches the session, and its smallest and largest pool serve", run: scenarioClient},
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			scenario.run(t, server, reader)
		})
	}
}

// grantSelect lets the reader role select the tables.
func grantSelect(t *testing.T, server *realPostgres, tables ...string) {
	t.Helper()

	server.exec(t, "GRANT SELECT ON "+strings.Join(tables, ", ")+" TO reader")
}

func scenarioGoff(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(t, goffTable("goff"),
		`INSERT INTO goff (flag_name, flagset, config) VALUES
('zeta', 'default', '{"variations":{"on":true},"targeting":[{"query":"key eq \"x\"","variation":"on"}],`+
			`"defaultRule":{"variation":"on"}}'),
('alpha', 'default', '{"percentage":12.5,"count":3,"big":1099511627776,"off":false}'),
('beta', 'other', '{"v":1}')`)
	grantSelect(t, server, "goff")

	obj, err := read(t.Context(), storeOn(t, reader, nil), "goff.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":{"percentage":12.5,"count":3,"big":1099511627776,"off":false},`+
		`"beta":{"v":1},`+
		`"zeta":{"variations":{"on":true},"targeting":[{"query":"key eq \"x\"","variation":"on"}],`+
		`"defaultRule":{"variation":"on"}}}`, string(obj.Bytes))

	// the retriever of GO Feature Flag gives the same flags for the default flag set
	old := &postgresqlretriever.Retriever{URI: reader, Table: "goff"}
	require.NoError(t, old.Init(logctx.With(t.Context(), nilguard.Discard()), nil))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = old.Shutdown(t.Context()) })

	theirs, err := old.Retrieve(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, string(theirs), string(obj.Bytes))
}

func scenarioChanged(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(
		t,
		goffTable("changes"),
		`INSERT INTO changes (flag_name, flagset, config) VALUES ('a', 'default', '{"v":1}')`,
	)
	grantSelect(t, server, "changes")

	store := storeOn(t, reader, nil)

	first, err := read(t.Context(), store, "changes.json", "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, "changes.json", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// the same value, written again with the members in another order: the table did not change
	server.exec(t, `UPDATE changes SET config = '{"v":1}'::jsonb || '{}'::jsonb WHERE flag_name = 'a'`)

	_, err = read(t.Context(), store, "changes.json", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	server.exec(t, `UPDATE changes SET config = '{"v":2}' WHERE flag_name = 'a'`)

	next, err := read(t.Context(), store, "changes.json", first.ETag)
	require.NoError(t, err)
	assert.NotEqual(t, first.ETag, next.ETag)
	assert.JSONEq(t, `{"a":{"v":2}}`, string(next.Bytes))

	server.exec(t, `INSERT INTO changes (flag_name, flagset, config) VALUES ('b', 'default', '{}')`)

	added, err := read(t.Context(), store, "changes.json", next.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":2},"b":{}}`, string(added.Bytes))

	server.exec(t, `DELETE FROM changes`)

	empty, err := read(t.Context(), store, "changes.json", added.ETag)
	require.NoError(t, err)
	assert.Equal(t, "{}", string(empty.Bytes))
}

func scenarioBadRows(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(t, `CREATE TABLE bad (flag_name text, config text)`,
		`INSERT INTO bad VALUES ('a', '{"v":"first"}'), (NULL, '{}'), ('nullcfg', NULL), ('arr', '[1]'),
('str', '"x"'), ('broken', '{"a":'), ('a', '{"v":"second"}')`)
	grantSelect(t, server, "bad")

	logger, logs := capturedLogger()
	store := storeOn(t, reader, func(cfg *postgresstore.Config) { cfg.Logger = logger })

	obj, err := read(t.Context(), store, "bad.json", "")
	require.NoError(t, err)
	assert.JSONEq(
		t,
		`{"a":{"v":"second"}}`,
		string(obj.Bytes),
		"the definition that sorts last wins, whatever the row order",
	)
	assert.Contains(t, logs.String(), `"rows":1`, "the row without a flag name")
	assert.Contains(t, logs.String(), `"rows":4`, "the rows whose config is no JSON object")
	assert.Contains(t, logs.String(), `"replaced":1`)
}

func scenarioManyRows(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(t, goffTable("many"),
		`INSERT INTO many (flag_name, flagset, config)
SELECT 'flag-' || lpad(i::text, 5, '0'), 'default', jsonb_build_object('n', i) FROM generate_series(1, 5000) AS i`)
	grantSelect(t, server, "many")

	store := storeOn(t, reader, nil)

	obj, err := read(t.Context(), store, "many.json", "")
	require.NoError(t, err)
	assert.Equal(t, 5000, strings.Count(string(obj.Bytes), `"n":`))

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "many.json", Limit: 1000})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	// the connection of the failed read is free again
	for range 10 {
		_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "many.json", Limit: 1000})
		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	}

	again, err := read(t.Context(), store, "many.json", obj.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Empty(t, again.Bytes)
}

func scenarioMissing(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(t, goffTable("empty"))
	grantSelect(t, server, "empty")

	store := storeOn(t, reader, nil)

	_, err := read(t.Context(), store, "not_there.json", "")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	_, err = read(t.Context(), store, "no_schema.flags.json", "")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	obj, err := read(t.Context(), store, "empty.json", "")
	require.NoError(t, err)
	assert.Equal(t, "{}", string(obj.Bytes))
}

func scenarioFlagsetSchemaColumns(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(t, goffTable("sets"),
		`INSERT INTO sets (flag_name, flagset, config) VALUES ('a', 'team a', '{"v":1}'), ('b', 'team b', '{"v":2}'),
('c', 'default', '{"v":3}')`,
		`CREATE SCHEMA app`,
		`CREATE TABLE app.flags (k text, fs text, body jsonb)`,
		`INSERT INTO app.flags VALUES ('x', 's', '{"v":9}'), ('y', 't', '{"v":8}')`,
		`GRANT USAGE ON SCHEMA app TO reader`)
	grantSelect(t, server, "sets", "app.flags")

	store := storeOn(t, reader, nil)

	obj, err := read(t.Context(), store, "sets/team a.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":1}}`, string(obj.Bytes))

	obj, err = read(t.Context(), store, "sets/default.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"c":{"v":3}}`, string(obj.Bytes), "default is a flag set like any other here")

	obj, err = read(t.Context(), store, "sets/nobody.json", "")
	require.NoError(t, err)
	assert.Equal(t, "{}", string(obj.Bytes))

	_, err = read(t.Context(), store, "app.flags.json", "")
	require.ErrorIs(t, err, postgresstore.ErrColumn, "the default column names are not in the table")

	custom := storeOn(t, reader, func(cfg *postgresstore.Config) {
		cfg.Columns = postgresstore.Columns{FlagName: "k", Flagset: "fs", Config: colBody}
	})

	obj, err = read(t.Context(), custom, "app.flags.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":9},"y":{"v":8}}`, string(obj.Bytes))

	obj, err = read(t.Context(), custom, "app.flags/s.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"v":9}}`, string(obj.Bytes))
}

func scenarioSelectOnly(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	server.exec(t, goffTable("single"), goffTable("other"), goffTable("single_empty"),
		`INSERT INTO single (flag_name, flagset, config) VALUES ('a', 'default', '{}')`,
		`INSERT INTO other (flag_name, flagset, config) VALUES ('b', 'default', '{}')`)

	uri := server.createRole(t, "finder", "finder-pw")
	server.exec(t, "GRANT SELECT ON single, single_empty TO finder")

	store := storeOn(t, uri, nil)

	obj, err := read(t.Context(), store, "single.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, wantOneFlag, string(obj.Bytes))

	empty, err := read(t.Context(), store, "single_empty.json", "")
	require.NoError(t, err)
	assert.Equal(t, "{}", string(empty.Bytes))

	_, err = read(t.Context(), store, "other.json", "")
	assertDenied(t, err)

	// the role cannot write: the store has no statement that does, and the role would not be allowed
	conn, err := pgx.Connect(t.Context(), uri)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close(t.Context()) })

	_, err = conn.Exec(t.Context(), `INSERT INTO single (flag_name, flagset, config) VALUES ('x', 'default', '{}')`)
	require.Error(t, err)
}

func scenarioRevoked(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	server.exec(t, goffTable("revoke"), `INSERT INTO revoke (flag_name, flagset, config) VALUES ('a', 'default', '{}')`)

	uri := server.createRole(t, "revoked", "revoked-pw")
	server.exec(t, "GRANT SELECT ON revoke TO revoked")

	store := storeOn(t, uri, nil)

	held, err := read(t.Context(), store, "revoke.json", "")
	require.NoError(t, err)

	server.exec(t, "REVOKE SELECT ON revoke FROM revoked")

	for _, etag := range []string{"", held.ETag} {
		_, err = read(t.Context(), store, "revoke.json", etag)
		assertDenied(t, err)
	}

	server.exec(t, "GRANT SELECT ON revoke TO revoked")

	_, err = read(t.Context(), store, "revoke.json", held.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the flags did not change while the privilege was away")
}

func scenarioWrongLogin(t *testing.T, server *realPostgres, _ string) {
	t.Helper()

	server.exec(t, goffTable("login"))

	for name, uri := range map[string]string{
		"wrong password": userURI(server.host, "reader", "wrong-"+rootPassword()),
		"unknown user":   userURI(server.host, "nobody-"+rootPassword(), "x"),
	} {
		_, err := read(t.Context(), storeOn(t, uri, nil), "login.json", "")
		assertDenied(t, err)
		assert.NotContains(t, err.Error(), rootPassword(), name)
		assert.NotContains(t, err.Error(), server.host, name)
	}
}

func scenarioHostile(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	// every name is quoted: a dash, a quote, capitals, a keyword, a statement with a comment
	names := map[string]string{
		"my-flags.json":                   `"my-flags"`,
		"qu\"ote.json":                    `"qu""ote"`,
		"MixedCase.json":                  `"MixedCase"`,
		"select.json":                     `"select"`,
		"x; DROP TABLE victim; --.json":   `"x; DROP TABLE victim; --"`,
		"th\u00e4ngs and more.json":       "\"th\u00e4ngs and more\"",
		"my-schema.my-table.json":         `"my-schema"."my-table"`,
		"x'); DROP TABLE victim; --.json": `"x'); DROP TABLE victim; --"`,
	}

	server.exec(t, goffTable("victim"), `INSERT INTO victim (flag_name, flagset, config) VALUES ('v', 'default', '{}')`,
		`CREATE SCHEMA "my-schema"`, `GRANT USAGE ON SCHEMA "my-schema" TO reader`)
	grantSelect(t, server, "victim")

	for _, relation := range names {
		server.exec(t, `CREATE TABLE `+relation+` (flag_name text, config jsonb)`,
			`INSERT INTO `+relation+` VALUES ('k', '{"v":1}')`)
		grantSelect(t, server, relation)
	}

	store := storeOn(t, reader, nil)

	for key := range names {
		obj, err := read(t.Context(), store, key, "")
		require.NoError(t, err, key)
		assert.JSONEq(t, `{"k":{"v":1}}`, string(obj.Bytes), key)
	}

	var count int

	require.NoError(t, server.admin.QueryRow(t.Context(), "SELECT count(*) FROM victim").Scan(&count))
	assert.Equal(t, 1, count, "the table of the statements is still there, with its row")

	_, err := read(t.Context(), store, "mixedcase.json", "")
	require.ErrorIs(t, err, objectstore.ErrNotFound, "another case is another table")

	// the flag set is a value: a statement in it finds no row
	obj, err := read(t.Context(), store, "victim/'; DROP TABLE victim; --.json", "")
	require.NoError(t, err)
	assert.Equal(t, "{}", string(obj.Bytes))

	// names of the columns are quoted too
	server.exec(t, `CREATE TABLE cols (id serial, "flag-name" text, "co""nfig" jsonb)`,
		`INSERT INTO cols ("flag-name", "co""nfig") VALUES ('c', '{"v":1}')`)
	grantSelect(t, server, "cols")

	custom := storeOn(t, reader, func(cfg *postgresstore.Config) {
		cfg.Columns = postgresstore.Columns{FlagName: "flag-name", Config: `co"nfig`}
	})

	obj, err = read(t.Context(), custom, "cols.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"c":{"v":1}}`, string(obj.Bytes))
}

// The size limit bounds what the server sends: a value over it is not sent, and a table over it is cut.
func scenarioLimit(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(t, goffTable("bulk"),
		`INSERT INTO bulk (flag_name, flagset, config) VALUES ('small', 'default', '{"v":1}')`,
		`INSERT INTO bulk (flag_name, flagset, config)
SELECT 'big', 'default', jsonb_build_object('text', repeat('x', 20000000))`,
		`CREATE TABLE rowsmany (flag_name text, config jsonb)`,
		`INSERT INTO rowsmany SELECT 'flag-' || i, '{"n": 1}' FROM generate_series(1, 300000) AS i`)
	grantSelect(t, server, "bulk", "rowsmany")

	store := storeOn(t, reader, nil)

	// a config of 20 MB at a limit of 1 MB: refused, and the next read is fine
	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "bulk.json", Limit: 1 << 20})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	// 300000 rows at a limit of 10 KB: refused when the limit is passed
	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "rowsmany.json", Limit: 10 << 10})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	server.exec(t, "DELETE FROM bulk WHERE flag_name = 'big'")

	obj, err := read(t.Context(), store, "bulk.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"small":{"v":1}}`, string(obj.Bytes))

	// a value at the limit is read
	exact, err := store.Get(t.Context(), objectstore.GetRequest{Key: "bulk.json", Limit: int64(len(obj.Bytes))})
	require.NoError(t, err)
	assert.Equal(t, obj.ETag, exact.ETag)
}

func scenarioDropped(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(
		t,
		goffTable("flicker"),
		`INSERT INTO flicker (flag_name, flagset, config) VALUES ('a', 'default', '{}')`,
	)
	grantSelect(t, server, "flicker")

	store := storeOn(t, reader, nil)

	_, err := read(t.Context(), store, "flicker.json", "")
	require.NoError(t, err)

	server.exec(t, "DROP TABLE flicker")

	_, err = read(t.Context(), store, "flicker.json", "")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	server.exec(
		t,
		goffTable("flicker"),
		`INSERT INTO flicker (flag_name, flagset, config) VALUES ('b', 'default', '{}')`,
	)
	grantSelect(t, server, "flicker")

	obj, err := read(t.Context(), store, "flicker.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"b":{}}`, string(obj.Bytes))
}

func scenarioSpans(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	const marker = "planted-row-text-6d2a"

	server.exec(t, goffTable("spans"),
		`INSERT INTO spans (flag_name, flagset, config) VALUES ('a', '`+marker+`', '{"note":"`+marker+`"}')`)
	grantSelect(t, server, "spans")

	exporter, providers, provider := recorded()
	store := storeOn(t, reader, func(cfg *postgresstore.Config) { cfg.Tracing = providers })

	ctx, parent := provider.Tracer("test").Start(t.Context(), "poll")
	_, err := read(ctx, store, "spans/"+marker+".json", "")

	parent.End()
	require.NoError(t, err)

	var found bool

	for _, span := range spansOf(exporter) {
		if span.Name == spanSelect {
			found = true
		}

		for _, forbidden := range []string{marker, "reader-pw", "reader", "flag_name", "postgres://"} {
			assert.NotContains(t, everyText(span), forbidden, span.Name)
		}
	}

	assert.True(t, found, "a span for the statement")
}

// scenarioClient proves on a real server that the client section takes effect: the session carries its application name
// and timeout, and a pool with the smallest and the largest numbers of its ranges reads the table.
func scenarioClient(t *testing.T, server *realPostgres, reader string) {
	t.Helper()

	server.exec(t, goffTable("clientsec"),
		`INSERT INTO clientsec (flag_name, flagset, config) VALUES ('a', 'default', '{"v":1}')`)
	grantSelect(t, server, "clientsec")

	for name, client := range map[string]map[string]any{
		"smallest": {keyMaxConns: 1, keyMinConns: 0, keyLifetime: "1s", keyHealth: "1s", keyConnect: "1s"},
		"largest": {
			keyMaxConns: 64, keyMinConns: 2, keyMinIdle: 2, keyLifetime: "24h", "maxConnIdleTime": "24h",
			keyHealth: "1h", keyConnect: "1m",
			keyRuntime: map[string]any{keyAppName: "client-section", keyStmtTimeout: "30s"},
		},
	} {
		store := storeOn(t, reader, func(cfg *postgresstore.Config) { cfg.Client = client })

		obj, err := read(t.Context(), store, "clientsec.json", "")
		require.NoError(t, err, name)
		assert.JSONEq(t, `{"a":{"v":1}}`, string(obj.Bytes), name)
	}

	var seen int

	require.NoError(t, server.admin.QueryRow(t.Context(),
		"SELECT count(*) FROM pg_stat_activity WHERE application_name = 'client-section'").Scan(&seen))
	assert.Positive(t, seen, "a session carries the application name of the client section")
}
