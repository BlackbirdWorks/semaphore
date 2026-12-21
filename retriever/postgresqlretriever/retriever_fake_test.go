package postgresqlretriever_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/postgresqlretriever"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	fakeUser   = "reader"
	fakeTable  = "flags"
	colName    = "name"
	colFlagset = "flagset"
)

// uriOf is the address of the fake: the pool runs each statement in one round trip, which is all the fake speaks.
func uriOf(srv *pgfake.Server) string {
	return srv.URI(fakeUser, fakePassword()) + "&default_query_exec_mode=exec"
}

func TestRetriever_Retrieve_Fake(t *testing.T) {
	t.Parallel()

	rowsA := []pgfake.Row{
		pgfake.JSON("zeta", `{"percentage":12.5}`).InFlagset("one"),
		pgfake.JSON("alpha", `{"count":3}`).InFlagset("two"),
		pgfake.JSON("mid", `{"off":false}`).InFlagset("one"),
	}

	tests := []struct {
		flagset  *string
		define   *pgfake.Columns
		columns  map[string]string
		name     string
		table    string
		wantBody string
		wantErr  string
		rows     []pgfake.Row
		wantArgs []string
		fault    pgfake.Fault
	}{
		{
			name: "no flag set reads every row ordered by name", rows: rowsA, table: fakeTable,
			wantBody: `{"alpha":{"count":3},"mid":{"off":false},"zeta":{"percentage":12.5}}`,
		},
		{
			name: "the default flag set reads every row", rows: rowsA, table: fakeTable, flagset: new("default"),
			wantBody: `{"alpha":{"count":3},"mid":{"off":false},"zeta":{"percentage":12.5}}`,
		},
		{
			name: "a named flag set reads its rows and binds its name", rows: rowsA, table: fakeTable,
			flagset: new("one"), wantBody: `{"mid":{"off":false},"zeta":{"percentage":12.5}}`,
			wantArgs: []string{"one"},
		},
		{
			name: "custom column names are used", table: fakeTable,
			columns: map[string]string{"flag_name": colName, "config": "body"},
			define:  &pgfake.Columns{FlagName: colName, Flagset: colFlagset, Config: "body"},
			rows:    []pgfake.Row{pgfake.JSON("a", `{"x":1}`)}, wantBody: `{"a":{"x":1}}`,
		},
		{
			name: "a row whose config is not json is skipped", table: fakeTable,
			rows:     []pgfake.Row{pgfake.JSON("bad", `not json`), pgfake.JSON("good", `{"x":1}`)},
			wantBody: `{"good":{"x":1}}`,
		},
		{
			name: "a row with a null config is skipped", table: fakeTable,
			rows:     []pgfake.Row{{Name: "null"}, pgfake.JSON("good", `{"x":1}`)},
			wantBody: `{"good":{"x":1}}`,
		},
		{
			name: "an empty table is an empty document", table: fakeTable, wantBody: `{}`,
		},
		{
			name: "a missing table is an error", table: "nope", rows: rowsA, wantErr: `relation "nope" does not exist`,
		},
		{
			name: "a role that cannot select is an error", table: fakeTable, rows: rowsA,
			fault: pgfake.FaultPermission, wantErr: "permission denied",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := pgfake.New(t)

			if tt.define != nil {
				srv.Define("", fakeTable, *tt.define, tt.rows...)
			} else {
				srv.Set("", fakeTable, tt.rows...)
			}

			srv.Inject(tt.fault)

			r := postgresqlretriever.Retriever{URI: uriOf(srv), Table: tt.table, Columns: tt.columns}

			require.NoError(t, r.Init(context.Background(), tt.flagset))
			t.Cleanup(func() { assert.NoError(t, r.Shutdown(context.Background())) })

			got, err := r.Retrieve(context.Background())

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, tt.wantBody, string(got))

			args := srv.Arguments()

			assert.Equal(t, tt.wantArgs, args[len(args)-1], "the bind parameters of the select")
		})
	}
}

func TestRetriever_Lifecycle_Fake(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Set("", fakeTable, pgfake.JSON("a", `{}`))

	r := postgresqlretriever.Retriever{URI: uriOf(srv), Table: fakeTable}

	assert.Equal(t, retriever.RetrieverNotReady, r.Status(), "before Init")
	assert.Equal(t, "json", r.OutputFormat())

	_, err := r.Retrieve(context.Background())
	require.ErrorContains(t, err, "database connection pool is not initialized")

	require.NoError(t, r.Init(context.Background(), nil))
	assert.Equal(t, retriever.RetrieverReady, r.Status())

	require.NoError(t, r.Shutdown(context.Background()))
	assert.Equal(t, retriever.RetrieverNotReady, r.Status(), "after Shutdown")

	_, err = r.Retrieve(context.Background())
	require.ErrorContains(t, err, "database connection pool is not initialized")

	var none *postgresqlretriever.Retriever

	assert.Equal(t, retriever.RetrieverNotReady, none.Status(), "a nil retriever is not ready")
}

func TestPoolRegistry_SharedPool_Fake(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	uri := uriOf(srv)
	pools := postgresqlretriever.NewPoolRegistry()

	first, err := pools.GetPool(context.Background(), uri)
	require.NoError(t, err)

	second, err := pools.GetPool(context.Background(), uri)
	require.NoError(t, err)

	assert.Same(t, first, second, "one pool for one URI")

	pools.ReleasePool(context.Background(), uri)
	require.NoError(t, second.Ping(context.Background()), "one holder is left, the pool is open")

	pools.ReleasePool(context.Background(), uri)
	require.Error(t, second.Ping(context.Background()), "the last holder is gone, the pool is closed")

	third, err := pools.GetPool(context.Background(), uri)
	require.NoError(t, err)
	assert.NotSame(t, first, third, "a released URI gets a new pool")
	pools.ReleasePool(context.Background(), uri)
}

func TestRetriever_DebugLogsOmitSQLAndArgs(t *testing.T) {
	t.Parallel()

	secretFlagset := testsecret.Decode("c2Vuc2l0aXZlLWZsYWdzZXQtOQ==")
	secretCol := testsecret.Decode("c2Vuc2l0aXZlX2NvbmZpZ19jb2w=")
	secretTable := testsecret.Decode("c2Vuc2l0aXZlX2ZsYWdzX3RibA==")

	srv := pgfake.New(t)
	srv.Define("", secretTable,
		pgfake.Columns{FlagName: "name", Flagset: colFlagset, Config: secretCol},
		pgfake.JSON("alpha", `{"count":1}`).InFlagset(secretFlagset),
	)

	r := postgresqlretriever.Retriever{
		URI:     uriOf(srv),
		Table:   secretTable,
		Columns: map[string]string{"flag_name": "name", "config": secretCol, colFlagset: colFlagset},
	}

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(t.Context(), logger)
	flagset := secretFlagset

	require.NoError(t, r.Init(ctx, &flagset))
	t.Cleanup(func() { assert.NoError(t, r.Shutdown(context.Background())) })

	body, err := r.Retrieve(ctx)
	require.NoError(t, err)
	assert.Contains(t, string(body), "alpha")

	var queryLogged bool

	for _, entry := range logs.All() {
		if strings.Contains(entry.Message, "Executing PostgreSQL query") {
			queryLogged = true
		}

		assert.NotContains(t, entry.Message, "SELECT")
		assert.NotContains(t, entry.Message, secretTable)

		for k, v := range entry.ContextMap() {
			assert.NotEqual(t, "query", k)
			assert.NotEqual(t, "args", k)
			assert.NotEqual(t, "columns", k)

			rendered := fmt.Sprint(v)
			assert.NotContains(t, rendered, "SELECT")
			assert.NotContains(t, rendered, secretTable)
			assert.NotContains(t, rendered, secretCol)
			assert.NotContains(t, rendered, secretFlagset)
		}
	}

	assert.True(t, queryLogged)
}

func fakePassword() string {
	return testsecret.Decode("cmVhZGVyLXB3")
}

// A Shutdown beside a Retrieve and a Status neither races with them nor takes the pool from under the query: the
// Retrieve gets the flags, the error of a closed pool, or the error of a retriever that is not initialised.
func TestRetriever_ShutdownBesideRetrieve(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Set("", fakeTable, pgfake.JSON("a", `{}`))

	r := postgresqlretriever.Retriever{URI: uriOf(srv), Table: fakeTable}

	require.NoError(t, r.Init(context.Background(), nil))

	var wg sync.WaitGroup

	wg.Go(func() {
		_, err := r.Retrieve(context.Background())
		testhelpers.LogError(t, err)
	})

	wg.Go(func() { assert.NoError(t, r.Shutdown(context.Background())) })

	wg.Go(func() { _ = r.Status() })

	wg.Wait()
}

// The line of an Init goes to the logger of the context of the call, with the attributes that logger carries; a
// context without a logger logs to the default logger and does not panic.
func TestRetriever_Init_LogsThroughTheContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		withLogger bool
	}{
		{name: "the context carries a logger", withLogger: true},
		{name: "the context carries no logger"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := pgfake.New(t)
			r := postgresqlretriever.Retriever{URI: uriOf(srv), Table: "flags"}

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := t.Context()

			if tt.withLogger {
				ctx = logctx.With(ctx, logger.With(slog.String("probe", "postgres")))
			}

			flagset := "fs"

			require.NoError(t, r.Init(ctx, &flagset))
			t.Cleanup(func() { assert.NoError(t, r.Shutdown(context.Background())) })

			if !tt.withLogger {
				assert.Zero(t, logs.Len())

				return
			}

			entries := logs.FilterMessage("Initializing PostgreSQL retriever").All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, "postgres", entries[0].ContextMap()["probe"])
		})
	}
}
