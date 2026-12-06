package storebuild_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

const (
	pgURIEnv   = "PG_URI"
	pgURIField = "uri"
	pgCAKey    = "    tls: {caBundleFile: /etc/ca.pem}\n"
	barePGURI  = "postgres://h:1/flags"
)

func pgDoc(extra string) string {
	return "version: 2\nconnections:\n  db:\n    type: postgresql\n    uri: {fromEnv: " + pgURIEnv + "}\n" + extra
}

// The store of a postgresql connection reads the table of the key, with the URI of the environment and the columns of
// the setting.
func TestPostgreSQL_Store(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Define("", "sets", pgfake.Columns{FlagName: "k", Flagset: "fs", Config: "body"}, pgfake.JSON("a", "{}"))

	opts := options(envMap{pgURIEnv: srv.URI("u", "p")}, nil)

	cfg, err := bootstrap.Parse(
		[]byte(
			pgDoc(
				"    timeouts: {request: 9s}\n    tls: {minVersion: \"1.3\"}\n"+
					"    columns: {flagName: k, flagset: fs, config: body}\n",
			),
		),
		nil,
		opts,
	)
	require.NoError(t, err)

	store, err := storebuild.PostgreSQL(
		t.Context(),
		cfg.Connections["db"].Cloud.Postgres,
		opts,
		tracing.Providers{},
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "sets.json", Limit: 1 << 20})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(obj.Bytes))
}

func TestPostgreSQL_StoreFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		env         envMap
		files       fileMap
		extra       string
		name        string
		wantContain string
	}{
		{name: "the URI is not in the environment", env: envMap{}, wantContain: pgURIField},
		{name: "the URI is empty", env: envMap{pgURIEnv: "  "}, wantContain: pgURIField},
		{
			name: "a URI the driver cannot parse", env: envMap{pgURIEnv: "postgres://u:CANARY@h:notaport/db"},
			wantErr: postgresstore.ErrURI, wantContain: "postgresql store",
		},
		{
			name:        "the bundle cannot be read",
			env:         envMap{pgURIEnv: barePGURI},
			extra:       pgCAKey,
			files:       fileMap{},
			wantContain: caBundleKey,
		},
		{
			name: "a postgresql bundle that holds no certificate", env: envMap{pgURIEnv: barePGURI},
			extra: pgCAKey, files: fileMap{caPath: pemText},
			wantErr: postgresstore.ErrTLS, wantContain: "postgresql store",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(pgDoc(tt.extra)), nil,
				options(envMap{pgURIEnv: barePGURI}, fileMap{caPath: pemText}))
			require.NoError(t, err)

			store, err := storebuild.PostgreSQL(
				t.Context(), cfg.Connections["db"].Cloud.Postgres, options(tt.env, tt.files), tracing.Providers{},
			)

			assertStoreRefused(t, store, err, tt.wantContain, tt.wantErr)
		})
	}
}

func TestPostgreSQLPool(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		env         envMap
		extra       string
		wantContain string
	}{
		{
			name:  "a pool with the settings of the connection",
			env:   envMap{pgURIEnv: barePGURI},
			extra: "    client: {maxConns: 5}\n",
		},
		{name: "pool: the URI is not in the environment", env: envMap{}, wantContain: pgURIField},
		{name: "pool: the URI is empty", env: envMap{pgURIEnv: "  "}, wantContain: pgURIField},
		{
			name:        "pool: a URI the driver cannot parse",
			env:         envMap{pgURIEnv: "postgres://u@h:notaport/db"},
			wantContain: "postgresql pool",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := options(tt.env, nil)

			cfg, err := bootstrap.Parse([]byte(pgDoc(tt.extra)), nil, opts)
			require.NoError(t, err)

			pool, err := storebuild.PostgreSQLPool(
				t.Context(),
				cfg.Connections["db"].Cloud.Postgres,
				opts,
				tracing.Providers{},
			)
			if tt.wantContain != "" {
				require.ErrorContains(t, err, tt.wantContain)
				assert.Nil(t, pool)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, int32(5), pool.Config().MaxConns)
			pool.Close()
		})
	}
}
