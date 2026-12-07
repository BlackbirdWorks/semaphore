package postgresstore_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/testhelpers/cutoff"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

func TestPostgresStore_Get(t *testing.T) {
	t.Parallel()

	null := pgfake.Row{Name: "null-config"}

	tests := []struct {
		columns       pgfake.Columns
		name          string
		key           string
		schema        string
		wantBody      string
		wantStatement string
		wantLog       string
		rows          []pgfake.Row
		wantArgs      []string
	}{
		{
			name: "a table as GO Feature Flag stores it", key: keyFlags, rows: goffRows(), wantBody: goffWant,
			wantStatement: guarded(`"flag_name"`, `"config"`, `"flags"`, ""),
		},
		{
			name: "members and numbers are written in canonical form", key: keyFlags,
			rows:     []pgfake.Row{pgfake.JSON("a", `{ "b": 1.0, "a": {"y": 1e2, "x": "ä"} }`)},
			wantBody: "{\"a\":{\"a\":{\"x\":\"ä\",\"y\":100},\"b\":1}}",
		},
		{name: "an empty table is the empty flag set", key: keyFlags, wantBody: "{}"},
		{
			name:          "a table of a schema",
			key:           "app.flags.json",
			schema:        "app",
			rows:          []pgfake.Row{pgfake.JSON(flagA, "{}")},
			wantBody:      wantOneFlag,
			wantStatement: guarded(`"flag_name"`, `"config"`, `"app"."flags"`, ""),
		},
		{
			name: "the rows of one flag set", key: "flags/team a.json",
			rows: []pgfake.Row{
				pgfake.JSON(flagA, "{}").InFlagset("team a"), pgfake.JSON("b", "{}").InFlagset("other"),
				pgfake.JSON("c", "{}"),
			},
			wantBody:      wantOneFlag,
			wantStatement: guarded(`"flag_name"`, `"config"`, `"flags"`, `"flagset"`),
			wantArgs:      []string{"team a"},
		},
		{
			name: "the names of the columns are the setting", key: keyFlags,
			columns:       pgfake.Columns{FlagName: "key", Flagset: "fs", Config: colBody},
			rows:          []pgfake.Row{pgfake.JSON(flagA, "{}")},
			wantBody:      wantOneFlag,
			wantStatement: guarded(`"key"`, `"body"`, `"flags"`, ""),
		},
		{
			name: "rows that are no flags are left out and counted", key: keyFlags,
			rows: []pgfake.Row{
				pgfake.JSON(
					flagA,
					"{}",
				),
				null,
				{NullName: true, Config: new("{}")},
				pgfake.JSON("array", "[1]"),
				pgfake.JSON("string", `"x"`),
				pgfake.JSON("null", "null"),
				pgfake.JSON("broken", `{"a":`),
				pgfake.JSON("dup-member", `{"a":1,"a":2}`),
			},
			wantBody: wantOneFlag, wantLog: `"rows":6`,
		},
		{
			name: "a flag name in two rows takes the definition that sorts last, in any order",
			key:  keyFlags,
			rows: []pgfake.Row{
				pgfake.JSON(flagA, `{"v":"b"}`),
				pgfake.JSON(flagA, `{"v":"a"}`),
				pgfake.JSON(flagA, `{"v":"c"}`),
			},
			wantBody: `{"a":{"v":"c"}}`,
			wantLog:  `"replaced":2`,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := capturedLogger()
			srv, store := fakeStore(t, func(cfg *postgresstore.Config) {
				cfg.Logger = logger
				cfg.Columns = postgresstore.Columns{
					FlagName: tcase.columns.FlagName, Flagset: tcase.columns.Flagset, Config: tcase.columns.Config,
				}
			})

			columns := tcase.columns
			if columns == (pgfake.Columns{}) {
				columns = pgfake.DefaultColumns()
			}

			srv.Define(tcase.schema, table, columns, tcase.rows...)

			obj, err := read(t.Context(), store, tcase.key, "")
			require.NoError(t, err)
			assert.Equal(t, tcase.wantBody, string(obj.Bytes))
			assert.NotEmpty(t, obj.ETag)
			assert.True(t, obj.Modified.IsZero(), "a table keeps no modification time")

			if tcase.wantStatement != "" {
				assert.Equal(t, []string{tcase.wantStatement}, srv.Statements())
				assert.Equal(t, [][]string{append([]string{limitArg}, tcase.wantArgs...)}, normalise(srv.Arguments()))
			}

			if tcase.wantLog != "" {
				assert.Contains(t, logs.String(), tcase.wantLog)
				assert.Contains(t, logs.String(), `"component":"postgresstore"`)

				// the service logger that the store was given is not changed: its own lines carry no component
				logger.Info("service line")
				assert.NotContains(t, lastLine(logs.String()), `"component"`)
			} else {
				assert.NotContains(t, logs.String(), `"level":"WARN"`)
				assert.NotContains(t, logs.String(), `"level":"ERROR"`)
				assert.Equal(t, 1, strings.Count(logs.String(), "\n"), "the one line about the missing update column")
			}
		})
	}
}

// normalise is the arguments with an empty list for a statement without any.
func normalise(args [][]string) [][]string {
	out := make([][]string, 0, len(args))

	for _, one := range args {
		if len(one) == 0 {
			one = nil
		}

		out = append(out, one)
	}

	return out
}

func TestPostgresStore_Get_ETag(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// the same rows, read in another order and with their members written in another order: the same ETag
	rows := goffRows()
	rows[0], rows[1] = rows[1], pgfake.JSON(
		"zeta",
		`{"targeting":[{"variation":"on","query":"key eq \"x\""}],"variations":{"on":true}}`,
	)
	srv.Set("", table, rows...)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// a changed row
	srv.Set("", table, append(rows, pgfake.JSON("new", "{}"))...)

	next, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.NotEqual(t, first.ETag, next.ETag)
}

func TestPostgresStore_Get_Key(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
	}{
		{name: "no suffix", key: "flags"},
		{name: "empty", key: ".json"},
		{name: "too long", key: strings.Repeat("t", 64) + ".json"},
		{name: "a dot in the table name", key: "a.b.c.json"},
		{name: "an empty flag set", key: "flags/.json"},
		{name: "a control character", key: "flags/a\x01.json"},
		{name: "a NUL in the table", key: "fl\x00ags.json"},
		{name: "invalid UTF-8", key: "fl\xffags.json"},
		{name: "a path", key: "../flags.json"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t, nil)
			srv.Set("", table, goffRows()...)

			_, err := read(t.Context(), store, tcase.key, "")
			require.ErrorIs(t, err, postgresstore.ErrKeyRefused)
			assertDenied(t, err)
			assert.Empty(t, srv.Statements(), "a refused key sends nothing")
			assert.Zero(t, srv.Connections(), "a refused key opens no connection")
		})
	}
}

// A name is any name that PostgreSQL accepts in quotes: the store quotes it, so a quote in it is doubled and nothing in
// it ends the name or starts a statement. The fake reads the name back out of the quotes.
func TestPostgresStore_Get_QuotedNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		key          string
		schema       string
		table        string
		columns      postgresstore.Columns
		wantRelation string
		wantColumn   string
	}{
		{name: "a dash", key: "my-flags.json", table: "my-flags", wantRelation: `"my-flags"`},
		{name: "a space and capitals", key: "My Flags.json", table: "My Flags", wantRelation: `"My Flags"`},
		{name: "a double quote", key: `fl"ags.json`, table: `fl"ags`, wantRelation: `"fl""ags"`},
		{
			name: "a statement and a comment", key: "x; DROP TABLE y --.json", table: "x; DROP TABLE y --",
			wantRelation: `"x; DROP TABLE y --"`,
		},
		{name: "unicode", key: "th\u00e4ngs.json", table: "th\u00e4ngs", wantRelation: "\"th\u00e4ngs\""},
		{
			name: "a schema with a dash", key: "my-app.flags.json", schema: "my-app", table: table,
			wantRelation: `"my-app"."flags"`,
		},
		{
			name: "columns with quotes", key: keyFlags, table: table,
			columns:      postgresstore.Columns{FlagName: `n"; --`, Config: "c d", Flagset: "f-s"},
			wantRelation: `"flags"`, wantColumn: `"n""; --"`,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t, func(cfg *postgresstore.Config) { cfg.Columns = tcase.columns })

			columns := pgfake.DefaultColumns()
			if tcase.columns != (postgresstore.Columns{}) {
				columns = pgfake.Columns{
					FlagName: tcase.columns.FlagName, Flagset: tcase.columns.Flagset, Config: tcase.columns.Config,
				}
			}

			srv.Define(tcase.schema, tcase.table, columns, pgfake.JSON(flagA, "{}"))

			obj, err := read(t.Context(), store, tcase.key, "")
			require.NoError(t, err)
			assert.JSONEq(t, wantOneFlag, string(obj.Bytes))

			statements := srv.Statements()
			require.Len(t, statements, 1)
			assert.Contains(t, statements[0], " FROM "+tcase.wantRelation)

			if tcase.wantColumn != "" {
				assert.True(t, strings.HasPrefix(statements[0], "SELECT "+tcase.wantColumn+","), statements[0])
			}
		})
	}
}

func TestPostgresStore_Get_Rules(t *testing.T) {
	t.Parallel()

	t.Run("a table that is not there", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)

		_, err := read(t.Context(), store, keyFlags, "")
		require.ErrorIs(t, err, objectstore.ErrNotFound)

		srv.Set("", table, goffRows()...)

		_, err = read(t.Context(), store, keyFlags, "")
		require.NoError(t, err, "the table that appears is read")

		srv.Drop("", table)

		_, err = read(t.Context(), store, keyFlags, "")
		require.ErrorIs(t, err, objectstore.ErrNotFound)
	})

	t.Run("a version", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)
		srv.Set("", table, goffRows()...)

		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, VersionID: "v1", Limit: limit})
		require.ErrorIs(t, err, objectstore.ErrNotFound)
	})

	t.Run("a table over the limit", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)
		srv.Set("", table, goffRows()...)

		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 20})
		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	})

	t.Run("a table at the limit", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)
		srv.Set("", table, goffRows()...)

		obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: int64(len(goffWant))})
		require.NoError(t, err)
		assert.JSONEq(t, goffWant, string(obj.Bytes))
	})

	t.Run("a negative limit", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)
		srv.Set("", table, goffRows()...)

		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: -1})
		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	})

	t.Run("a table closed after a failure keeps no connection", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)

		rows := make([]pgfake.Row, 0, 50)
		for i := range 50 {
			rows = append(rows, pgfake.JSON(fmt.Sprintf("flag-%02d", i), "{}"))
		}

		srv.Set("", table, rows...)

		// more reads over the limit than the pool has connections: a read that left its connection busy would block the
		// next one until the request timeout
		for range 12 {
			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 20})
			require.ErrorIs(t, err, objectstore.ErrTooLarge)
		}

		obj, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.Contains(t, string(obj.Bytes), "flag-49")
	})
}

func TestPostgresStore_Get_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantCause     error
		name          string
		wantReason    string
		fault         pgfake.Fault
		wantRetryable bool
	}{
		{
			name:       "a role without the privilege",
			fault:      pgfake.FaultPermission,
			wantCause:  postgresstore.ErrAccessRefused,
			wantReason: objectstore.ReasonDenied,
		},
		{
			name: "a server that fails", fault: pgfake.FaultShutdown, wantCause: postgresstore.ErrUnavailable,
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name:          "a server that drops the connection",
			fault:         pgfake.FaultDrop,
			wantCause:     postgresstore.ErrUnavailable,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t, nil)
			srv.Set("", table, goffRows()...)

			held, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			srv.Inject(tcase.fault)

			for _, etag := range []string{"", held.ETag} {
				_, err = read(t.Context(), store, keyFlags, etag)
				require.ErrorIs(t, err, tcase.wantCause)

				fetch, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "%T", err)
				assert.Equal(t, tcase.wantReason, fetch.Reason)
				assert.Equal(t, tcase.wantRetryable, fetch.Retryable)
			}

			srv.Inject(pgfake.FaultNone)

			_, err = read(t.Context(), store, keyFlags, held.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified, "the store is back with the server")
		})
	}

	t.Run("a column that is not in the table", func(t *testing.T) {
		t.Parallel()

		logger, logs := capturedLogger()
		srv, store := fakeStore(t, func(cfg *postgresstore.Config) {
			cfg.Columns = postgresstore.Columns{Config: colBody}
			cfg.Logger = logger
		})
		srv.Set("", table, goffRows()...)

		_, err := read(t.Context(), store, keyFlags, "")
		require.ErrorIs(t, err, postgresstore.ErrColumn)

		// the reader tells only that the read failed: the store says which setting is wrong, with names and no values
		assert.Contains(t, logs.String(), "a configured column is not in the table")
		assert.Contains(t, logs.String(), `"component":"postgresstore"`)
		assert.Contains(t, logs.String(), `"table":"flags"`)
		assert.Contains(t, logs.String(), `"config":"body"`)
		assert.Contains(t, logs.String(), `"flagName":"flag_name"`)
		assert.NotContains(t, logs.String(), readerPW)

		fetch, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok)
		assert.Equal(t, objectstore.ReasonError, fetch.Reason)
		assert.True(t, fetch.Retryable)
	})

	t.Run("a login that fails", func(t *testing.T) {
		t.Parallel()

		srv := pgfake.New(t)
		srv.Require(reader, readerPW)
		srv.Set("", table, goffRows()...)

		store := storeOn(t, srv.URI(reader, "wrong"), nil)

		_, err := read(t.Context(), store, keyFlags, "")
		require.ErrorIs(t, err, postgresstore.ErrAccessRefused)
		assertDenied(t, err)

		_, err = read(t.Context(), storeOn(t, srv.URI(reader, readerPW), nil), keyFlags, "")
		require.NoError(t, err)
	})

	t.Run("a server that is not there", func(t *testing.T) {
		t.Parallel()

		// an address that nobody serves for the whole test: a closed server could give its port to another test
		srv := pgfake.New(t)
		uri := strings.Replace(srv.URI(reader, readerPW), srv.Host(), cutoff.Address(t), 1)

		_, err := read(t.Context(), storeOn(t, uri, nil), keyFlags, "")
		require.ErrorIs(t, err, postgresstore.ErrUnavailable)
	})

	t.Run("a closed store", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)
		srv.Set("", table, goffRows()...)

		require.NoError(t, store.Close(context.Background()))

		_, err := read(t.Context(), store, keyFlags, "")
		require.ErrorIs(t, err, postgresstore.ErrUnavailable)
	})
}

func assertDenied(t *testing.T, err error) {
	t.Helper()

	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok, "%T %v", err, err)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.False(t, fetch.Retryable)
}

func TestPostgresStore_Close(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	// The server counts every TCP connection that it accepts. That is at least the one of the read, and can be more:
	// the pool may open another one, and the driver opens one more for the cancel request of a statement whose context
	// ends while it runs. How many is no part of the contract; what Close promises is that none stays open.
	assert.GreaterOrEqual(t, srv.Connections(), 1, "the read opened a connection")

	require.NoError(t, store.Close(context.Background()))
	require.NoError(t, srv.AwaitNoConnections(t.Context()), "the pool closes every connection that the server saw")
	require.NoError(t, store.Close(context.Background()), "a second close is harmless")
}

// Close stops waiting for a pool whose connection is in use when its context ends, and the pool finishes closing when
// the request returns.
func TestPostgresStore_Close_IsBoundedByItsContext(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)

	// the first read asks the catalog; the read that is held then is a single statement
	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	entered := make(chan struct{})
	release := make(chan struct{})

	var once sync.Once

	srv.Hold(func(ctx context.Context) error {
		once.Do(func() { close(entered) })

		select {
		case <-release:
		case <-ctx.Done():
		}

		return nil
	})

	got := make(chan error, 1)

	go func() {
		_, readErr := read(t.Context(), store, keyFlags, "")
		got <- readErr
	}()

	<-entered

	ended, end := context.WithCancel(t.Context())
	end()

	require.ErrorIs(t, store.Close(ended), context.Canceled)

	close(release)
	require.NoError(t, <-got)
	require.NoError(t, store.Close(t.Context()), "the pool closes once its connection is back")
	require.NoError(t, srv.AwaitNoConnections(t.Context()))
}

func TestPostgresStore_Get_Limit(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)

	size := int64(len(goffWant))

	tests := []struct {
		wantErr error
		name    string
		etag    string
		limit   int64
	}{
		{name: "one byte over", limit: size - 1, wantErr: objectstore.ErrTooLarge},
		{name: "zero", limit: 0, wantErr: objectstore.ErrTooLarge},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			obj, err := store.Get(
				t.Context(),
				objectstore.GetRequest{Key: keyFlags, ETag: tcase.etag, Limit: tcase.limit},
			)
			require.ErrorIs(t, err, tcase.wantErr)
			assert.Empty(t, obj.Bytes, "a failed read returns no body")
		})
	}
}

// The line of the rows that are left out comes when they appear and when their number changes: a poll of the same
// state logs nothing, and it comes again after the condition cleared and came back. The first line is the one about the
// table having no update column.
func TestPostgresStore_Get_LeftOutIsLoggedOnChange(t *testing.T) {
	t.Parallel()

	logger, logs := capturedLogger()
	srv, store := fakeStore(t, func(cfg *postgresstore.Config) { cfg.Logger = logger })

	steps := []struct {
		name      string
		rows      []pgfake.Row
		wantLines int
	}{
		{
			name: "one row left out", wantLines: 2,
			rows: []pgfake.Row{pgfake.JSON(flagA, "{}"), pgfake.JSON("array", "[1]")},
		},
		{
			name: "the same state", wantLines: 2,
			rows: []pgfake.Row{pgfake.JSON(flagA, "{}"), pgfake.JSON("array", "[1]")},
		},
		{
			name: "two rows left out", wantLines: 3,
			rows: []pgfake.Row{pgfake.JSON(flagA, "{}"), pgfake.JSON("array", "[1]"), pgfake.JSON("string", `"x"`)},
		},
		{name: "clean again", rows: []pgfake.Row{pgfake.JSON(flagA, "{}")}, wantLines: 4},
		{
			name: "one row left out again", wantLines: 5,
			rows: []pgfake.Row{pgfake.JSON(flagA, "{}"), pgfake.JSON("array", "[1]")},
		},
	}

	for _, step := range steps {
		srv.Define("", table, pgfake.DefaultColumns(), step.rows...)

		_, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err, step.name)
		assert.Equal(t, step.wantLines, strings.Count(logs.String(), "postgresql table: "), step.name)
	}
}
