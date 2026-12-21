package pgfake_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

const (
	selectAll = `SELECT "flag_name", "config" FROM "flags"`
	selectSet = `SELECT "flag_name", "config" FROM "flags" WHERE "flagset" = $1`
)

// connect opens a connection of the driver on the URI, in the mode that sends the statement without preparing it.
func connect(ctx context.Context, t *testing.T, uri string, mode pgx.QueryExecMode) (*pgx.Conn, error) {
	t.Helper()

	cfg, err := pgx.ParseConfig(uri)
	require.NoError(t, err)

	cfg.DefaultQueryExecMode = mode

	got, callErr := pgx.ConnectConfig(ctx, cfg)
	if callErr != nil {
		return got, fmt.Errorf("connect config: %w", callErr)
	}

	return got, nil
}

// names runs the statement and returns the names of the rows, and the error of the statement.
func names(ctx context.Context, conn *pgx.Conn, sql string, args ...any) ([]string, error) {
	rows, err := conn.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}

	var out []string

	for rows.Next() {
		var (
			name   string
			config []byte
		)

		err = rows.Scan(&name, &config)
		if err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}

		out = append(out, name)
	}

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("rows: %w", err)
	}

	return out, nil
}

func TestServer_Answers(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Set("", "flags", pgfake.JSON("a", "{}").InFlagset("one"), pgfake.JSON("b", "{}"), pgfake.Row{Name: "n"})
	srv.Set("app", "flags", pgfake.JSON("c", "{}"))
	srv.Define("", "custom", pgfake.Columns{FlagName: "k", Flagset: "f", Config: "v"}, pgfake.JSON("d", "{}"))

	tests := []struct {
		name      string
		sql       string
		wantState string
		args      []any
		wantNames []string
		mode      pgx.QueryExecMode
	}{
		{name: "the rows of a table", mode: pgx.QueryExecModeExec, sql: selectAll, wantNames: []string{"a", "b", "n"}},
		{
			name:      "the simple protocol",
			mode:      pgx.QueryExecModeSimpleProtocol,
			sql:       selectAll,
			wantNames: []string{"a", "b", "n"},
		},
		{name: "a flag set", mode: pgx.QueryExecModeExec, sql: selectSet, args: []any{"one"}, wantNames: []string{"a"}},
		{
			name: "a table of a schema", mode: pgx.QueryExecModeExec,
			sql: `SELECT "flag_name", "config" FROM "app"."flags"`, wantNames: []string{"c"},
		},
		{
			name: "the columns of the table", mode: pgx.QueryExecModeExec,
			sql: `SELECT "k", "v" FROM "custom" WHERE "f" = $1`, args: []any{"x"},
		},
		{
			name: "a table that is not there", mode: pgx.QueryExecModeExec,
			sql: `SELECT "flag_name", "config" FROM "nope"`, wantState: "42P01",
		},
		{
			name:      "a column that is not there",
			mode:      pgx.QueryExecModeExec,
			sql:       `SELECT "x", "config" FROM "flags"`,
			wantState: "42703",
		},
		{name: "a statement that is not the one", mode: pgx.QueryExecModeExec, sql: "SELECT 1", wantState: "42601"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			conn, err := connect(t.Context(), t, srv.URI("any", "any"), tcase.mode)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = conn.Close(context.WithoutCancel(t.Context())) })

			got, err := names(t.Context(), conn, tcase.sql, tcase.args...)
			if tcase.wantState != "" {
				pgErr, ok := errors.AsType[*pgconn.PgError](err)
				require.True(t, ok, "%v", err)
				assert.Equal(t, tcase.wantState, pgErr.Code)

				return
			}

			require.NoError(t, err)
			assert.ElementsMatch(t, tcase.wantNames, got)
		})
	}
}

func TestServer_Faults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantState string
		fault     pgfake.Fault
	}{
		{name: "no privilege", fault: pgfake.FaultPermission, wantState: "42501"},
		{name: "a shutdown", fault: pgfake.FaultShutdown, wantState: "57P01"},
		{name: "a dropped connection", fault: pgfake.FaultDrop},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := pgfake.New(t)
			srv.Set("", "flags", pgfake.JSON("a", "{}"))
			srv.Inject(tcase.fault)

			conn, err := connect(t.Context(), t, srv.URI("any", "any"), pgx.QueryExecModeExec)
			require.NoError(t, err)

			_, err = names(t.Context(), conn, selectAll)
			require.Error(t, err)

			pgErr, isServer := errors.AsType[*pgconn.PgError](err)
			assert.Equal(t, tcase.wantState != "", isServer)

			if isServer {
				assert.Equal(t, tcase.wantState, pgErr.Code)
			}

			assert.Equal(t, []string{selectAll}, srv.Statements())
		})
	}
}

func TestServer_Login(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Require("reader", "pw")

	tests := []struct {
		name      string
		user      string
		password  string
		wantState string
	}{
		{name: "the right login", user: "reader", password: "pw"},
		{name: "a wrong password", user: "reader", password: "no", wantState: "28P01"},
		{name: "a wrong user", user: "other", password: "pw", wantState: "28P01"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			conn, err := connect(t.Context(), t, srv.URI(tcase.user, tcase.password), pgx.QueryExecModeExec)
			if tcase.wantState != "" {
				pgErr, ok := errors.AsType[*pgconn.PgError](err)
				require.True(t, ok, "%v", err)
				assert.Equal(t, tcase.wantState, pgErr.Code)

				return
			}

			require.NoError(t, err)
			require.NoError(t, conn.Close(t.Context()))
		})
	}
}

func TestServer_Hold(t *testing.T) {
	t.Parallel()

	tests := []struct {
		hold func(*pgfake.Server, func(context.Context) error)
		name string
	}{
		{name: "a statement", hold: (*pgfake.Server).Hold},
		{name: "the start of a connection", hold: (*pgfake.Server).HoldStartup},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := pgfake.New(t)
			srv.Set("", "flags", pgfake.JSON("a", "{}"))

			reached := make(chan struct{}, 1)

			tcase.hold(srv, func(ctx context.Context) error {
				reached <- struct{}{}

				<-ctx.Done()

				return fmt.Errorf("held: %w", ctx.Err())
			})

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			go func() {
				<-reached
				cancel()
			}()

			conn, err := connect(ctx, t, srv.URI("any", "any"), pgx.QueryExecModeExec)
			if err == nil {
				_, err = names(ctx, conn, selectAll)
			}

			require.Error(t, err, "the client that goes away ends the wait")
			require.NoError(t, srv.AwaitNoConnections(t.Context()))
		})
	}
}

func TestServer_TLS(t *testing.T) {
	t.Parallel()

	pair := certificate(t)

	srv := pgfake.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{pair}})
	srv.Set("", "flags", pgfake.JSON("a", "{}"))

	conn, err := connect(t.Context(), t, srv.URI("any", "any"), pgx.QueryExecModeExec)
	require.NoError(t, err)

	got, err := names(t.Context(), conn, selectAll)
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, got)

	// a client that does not ask for TLS is refused
	_, err = connect(
		t.Context(),
		t,
		"postgres://u:"+testsecret.Decode("cA==")+"@"+srv.Host()+"/flags?sslmode=disable",
		pgx.QueryExecModeExec,
	)
	require.Error(t, err)
}

func TestServer_AwaitNoConnections(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)

	conn, err := connect(t.Context(), t, srv.URI("any", "any"), pgx.QueryExecModeExec)
	require.NoError(t, err)

	ended, end := context.WithCancel(t.Context())
	end()

	require.Error(t, srv.AwaitNoConnections(ended), "a connection is open")
	assert.Equal(t, 1, srv.Connections())

	require.NoError(t, conn.Close(t.Context()))
	require.NoError(t, srv.AwaitNoConnections(t.Context()))

	srv.Close()
	srv.Close() // a second close is harmless
}

// The statement of the flag source: a config over the limit is NULL and flagged, and the counters tell what was sent.
func TestServer_GuardedStatement(t *testing.T) {
	t.Parallel()

	const (
		plain  = `SELECT "flag_name", CASE WHEN octet_length("config"::text) > $1::bigint THEN NULL ELSE "config" END, `
		over   = `octet_length("config"::text) > $1::bigint FROM "flags"`
		other  = `octet_length("body"::text) > $1::bigint FROM "flags"`
		quoted = `SELECT "a""b", CASE WHEN octet_length("config"::text) > $1::bigint THEN NULL ELSE "config" END, ` +
			`octet_length("config"::text) > $1::bigint FROM "my-app"."fl""ags" WHERE "flag set" = $2`
	)

	srv := pgfake.New(t)
	srv.Set(
		"",
		"flags",
		pgfake.JSON("small", "{}"),
		pgfake.JSON("big", `{"text":"xxxxxxxxxx"}`),
		pgfake.Row{Name: "null"},
	)
	srv.Define("my-app", `fl"ags`, pgfake.Columns{FlagName: `a"b`, Flagset: "flag set", Config: "config"},
		pgfake.JSON("in", "{}").InFlagset("s"), pgfake.JSON("out", "{}").InFlagset("t"))

	conn, err := connect(t.Context(), t, srv.URI("any", "any"), pgx.QueryExecModeExec)
	require.NoError(t, err)

	rows, err := conn.Query(t.Context(), plain+over, int64(5))
	require.NoError(t, err)

	type answer struct {
		over   *bool
		config []byte
	}

	got := map[string]answer{}

	for rows.Next() {
		var (
			name string
			one  answer
		)

		require.NoError(t, rows.Scan(&name, &one.config, &one.over))

		got[name] = one
	}

	require.NoError(t, rows.Err())
	require.Len(t, got, 3)
	assert.Equal(t, "{}", string(got["small"].config))
	assert.False(t, *got["small"].over)
	assert.Nil(t, got["big"].config, "a config over the limit is not sent")
	assert.True(t, *got["big"].over)
	assert.Nil(t, got["null"].over, "NULL has no size")

	assert.Equal(t, 3, srv.RowsSent())
	assert.Equal(t, 2, srv.ConfigBytesSent())

	// the names are read out of the quotes, and the flag set is the second parameter
	setRows, err := conn.Query(t.Context(), quoted, int64(5), "s")
	require.NoError(t, err)

	var inSet []string

	for setRows.Next() {
		var (
			name   string
			config []byte
			size   *bool
		)

		require.NoError(t, setRows.Scan(&name, &config, &size))

		inSet = append(inSet, name)
	}

	require.NoError(t, setRows.Err())
	assert.Equal(t, []string{"in"}, inSet)

	// a statement of two different config columns is none of the two
	refused, err := conn.Query(t.Context(), plain+other, int64(5))
	require.NoError(t, err)
	refused.Close()
	require.Error(t, refused.Err())
}

func TestServer_StartupParams(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)

	conn, err := connect(t.Context(), t, srv.URI("any", "any")+"&application_name=probe", pgx.QueryExecModeExec)
	require.NoError(t, err)
	require.NoError(t, conn.Close(t.Context()))

	starts := srv.StartupParams()
	require.Len(t, starts, 1)
	assert.Equal(t, "any", starts[0]["user"])
	assert.Equal(t, "probe", starts[0]["application_name"])
}
