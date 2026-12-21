package postgresstore_test

import (
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	keyRuntime     = "runtimeParams"
	keyAppName     = "application_name"
	keyConnect     = "connectTimeout"
	keyLifetime    = "maxConnLifetime"
	keyMinConns    = "minConns"
	keyMinIdle     = "minIdleConns"
	wantUnknown    = "unknown key"
	keyMaxConns    = "maxConns"
	keyHealth      = "healthCheckPeriod"
	keyStmtTimeout = "statement_timeout"
)

const poolMaxForTest = 64

func parsed(t *testing.T) *pgxpool.Config {
	t.Helper()

	cfg, err := pgxpool.ParseConfig(
		"postgres://u:" + testsecret.Decode("cHc=") + "@127.0.0.1:5432/flags?connect_timeout=7",
	)
	require.NoError(t, err)

	return cfg
}

func TestApplyClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw     map[string]any
		check   func(t *testing.T, cfg *pgxpool.Config)
		name    string
		wantErr string
	}{
		{
			name: "pool and session",
			raw: map[string]any{
				keyMaxConns: 9, "MinConns": 2, keyMinIdle: 1, keyLifetime: "30m", "maxConnLifetimeJitter": "1m",
				"maxConnIdleTime": "5m", keyHealth: "10s", keyConnect: "3s",
				keyRuntime: map[string]any{
					keyAppName: "relay one", keyStmtTimeout: "5s", "lock_timeout": "100ms",
					"idle_in_transaction_session_timeout": "30000",
				},
			},
			check: func(t *testing.T, cfg *pgxpool.Config) {
				t.Helper()
				assert.Equal(t, int32(9), cfg.MaxConns)
				assert.Equal(t, int32(2), cfg.MinConns)
				assert.Equal(t, int32(1), cfg.MinIdleConns)
				assert.Equal(t, 30*time.Minute, cfg.MaxConnLifetime)
				assert.Equal(t, time.Minute, cfg.MaxConnLifetimeJitter)
				assert.Equal(t, 5*time.Minute, cfg.MaxConnIdleTime)
				assert.Equal(t, 10*time.Second, cfg.HealthCheckPeriod)
				assert.Equal(t, 3*time.Second, cfg.ConnConfig.ConnectTimeout)
				assert.Equal(t, "relay one", cfg.ConnConfig.RuntimeParams[keyAppName])
				assert.Equal(t, "5s", cfg.ConnConfig.RuntimeParams[keyStmtTimeout])
				assert.Equal(t, "127.0.0.1", cfg.ConnConfig.Host, "the typed settings stay")
			},
		},
		{name: "none", check: func(t *testing.T, cfg *pgxpool.Config) {
			t.Helper()
			assert.Equal(t, 7*time.Second, cfg.ConnConfig.ConnectTimeout, "the URI stays")
		}},
		{
			name:    "host",
			raw:     map[string]any{"host": "evil"},
			wantErr: "client.host: invalid client setting: unknown key",
		},
		{name: "user", raw: map[string]any{"user": "x"}, wantErr: wantUnknown},
		{name: "password", raw: map[string]any{"password": testsecret.Decode("aHVudGVyMg==")}, wantErr: wantUnknown},
		{name: "tls", raw: map[string]any{"tlsConfig": map[string]any{}}, wantErr: wantUnknown},
		{name: "fallbacks", raw: map[string]any{"fallbacks": []any{}}, wantErr: wantUnknown},
		{name: "validate connect", raw: map[string]any{"validateConnect": "x"}, wantErr: wantUnknown},
		{name: "session attrs", raw: map[string]any{"targetSessionAttrs": "standby"}, wantErr: wantUnknown},
		{
			name:    "search path",
			raw:     map[string]any{keyRuntime: map[string]any{"search_path": "evil"}},
			wantErr: "client.runtimeParams.search_path: invalid client setting: refused: only application_name",
		},
		{
			name:    "role",
			raw:     map[string]any{keyRuntime: map[string]any{"role": "admin"}},
			wantErr: "client.runtimeParams.role: invalid client setting: refused",
		},
		{
			name:    "bad timeout value",
			raw:     map[string]any{keyRuntime: map[string]any{keyStmtTimeout: "5s; drop table x"}},
			wantErr: "client.runtimeParams.statement_timeout: invalid client setting: the value is not valid",
		},
		{
			name:    "bad name value",
			raw:     map[string]any{keyRuntime: map[string]any{keyAppName: "line\nbreak"}},
			wantErr: "client.runtimeParams.application_name: invalid client setting: the value is not valid",
		},
		{name: "too many", raw: map[string]any{keyMaxConns: 1000}, wantErr: "expected an integer from 1 to 64"},
		{name: "zero conns", raw: map[string]any{keyMaxConns: 0}, wantErr: "expected an integer from 1 to 64"},
		{
			name:    "min above max",
			raw:     map[string]any{keyMaxConns: 2, keyMinConns: 3},
			wantErr: "client.minConns: invalid client setting: expected at most maxConns",
		},
		{
			name:    "idle above max",
			raw:     map[string]any{keyMaxConns: 2, keyMinIdle: 3},
			wantErr: "client.minIdleConns: invalid client setting: expected at most maxConns",
		},
		{
			name:    "lifetime",
			raw:     map[string]any{keyLifetime: "1ns"},
			wantErr: "expected a duration from 1s to 24h0m0s",
		},
		{
			name:    "wrong type",
			raw:     map[string]any{keyMaxConns: "4"},
			wantErr: "client.maxConns: invalid client setting: expected an integer",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := parsed(t)
			before := cfg.MaxConns
			err := postgresstore.ApplyClient(cfg, tt.raw)

			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				require.ErrorContains(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "hunter2")
				assert.NotContains(t, err.Error(), "drop table")
				assert.Equal(t, before, cfg.MaxConns, "all or nothing")

				return
			}

			require.NoError(t, err)
			tt.check(t, cfg)
		})
	}
}

// A new field of the settings with a credential-like name fails here until it is classified.
func TestClientPolicy_ClassifiesEveryCredentialField(t *testing.T) {
	t.Parallel()

	unclassified, stale := optyaml.Unclassified(
		reflect.TypeFor[postgresstore.ClientSettings](), postgresstore.ClientPolicy(),
	)

	assert.Empty(t, unclassified)
	assert.Empty(t, stale)
}

// No number that the section accepts breaks the pool: every numeric key is bounded, and a store is built and serves a
// read with the smallest and the largest value of every range.
func TestClientPolicy_BoundsAreSafe(t *testing.T) {
	t.Parallel()

	policy := postgresstore.ClientPolicy()

	unbounded, stale := optyaml.Unbounded(reflect.TypeFor[postgresstore.ClientSettings](), policy)
	assert.Empty(t, unbounded, "give these numeric fields a range in ClientPolicy")
	assert.Empty(t, stale)

	for _, path := range slices.Sorted(maps.Keys(policy.Bounds)) {
		bound := policy.Bounds[path]

		for name, value := range map[string]int64{"minimum": bound.Min, "maximum": bound.Max} {
			t.Run(path+" "+name, func(t *testing.T) {
				t.Parallel()

				var given any = value

				field, _ := reflect.TypeFor[postgresstore.ClientSettings]().FieldByName(path)
				if field.Type == reflect.TypeFor[time.Duration]() {
					given = time.Duration(value).String()
				}

				raw := map[string]any{path: given}
				if path == "MinConns" || path == "MinIdleConns" {
					raw[keyMaxConns] = poolMaxForTest
				}

				srv, store := fakeStore(t, func(cfg *postgresstore.Config) { cfg.Client = raw })
				srv.Set("", table, goffRows()...)

				obj, err := read(t.Context(), store, keyFlags, "")
				require.NoError(t, err)
				assert.JSONEq(t, goffWant, string(obj.Bytes))
			})
		}
	}
}

// The client section reaches the connection: the session parameters are in the start message that the server gets.
func TestPostgresStore_ClientSectionReachesTheServer(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, func(cfg *postgresstore.Config) {
		cfg.Client = map[string]any{keyRuntime: map[string]any{
			keyAppName: "from-client", keyStmtTimeout: "7s",
		}}
	})
	srv.Set("", table, goffRows()...)

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	starts := srv.StartupParams()
	require.Len(t, starts, 1)
	assert.Equal(t, "from-client", starts[0][keyAppName])
	assert.Equal(t, "7s", starts[0][keyStmtTimeout])
	assert.Equal(t, reader, starts[0]["user"], "the login stays the one of the URI")
}

// A bad section stops the construction of the store with the class of an invalid setting and no value.
func TestPostgresStore_New_ClientSection(t *testing.T) {
	t.Parallel()

	store, err := postgresstore.New(t.Context(), &postgresstore.Config{
		URI: storekit.NewSecret(
			"postgres://u:" + testsecret.Decode("aHVudGVyMg==") + "@127.0.0.1:5432/flags",
		),
		Client: map[string]any{keyMaxConns: 100},
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Logger: nil,
		Columns: postgresstore.Columns{
			FlagName: "",
			Flagset:  "",
			Config:   "",
		},
		CABundlePEM: nil,
		Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		},
		MinTLSVersion:  0,
		RequestTimeout: 0,
	})

	require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
	require.ErrorIs(t, err, optyaml.ErrSetting)
	assert.NotContains(t, err.Error(), "hunter2")
	assert.Nil(t, store)
}

func TestCheckSettings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw     map[string]any
		name    string
		wantErr bool
	}{
		{name: "minConns without maxConns waits for the URI", raw: map[string]any{keyMinConns: 6}},
		{name: "minIdleConns without maxConns waits for the URI", raw: map[string]any{keyMinIdle: 6}},
		{
			name:    "minConns over an explicit maxConns",
			raw:     map[string]any{keyMaxConns: 4, keyMinConns: 6},
			wantErr: true,
		},
		{name: "minConns over its bound", raw: map[string]any{keyMinConns: 65}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := postgresstore.CheckSettings(parsed(t), tt.raw)
			if tt.wantErr {
				require.ErrorIs(t, err, optyaml.ErrSetting)

				return
			}

			require.NoError(t, err)
		})
	}
}
