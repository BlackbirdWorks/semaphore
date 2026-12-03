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

	return pgx.ConnectConfig(ctx, cfg)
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
	_, err = connect(t.Context(), t, "postgres://u:p@"+srv.Host()+"/flags?sslmode=disable", pgx.QueryExecModeExec)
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
