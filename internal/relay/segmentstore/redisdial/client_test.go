package redisdial_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The client section reaches the go-redis options that the dialer builds, next to the typed settings of the connection.
func TestOptions_ClientSection(t *testing.T) {
	t.Parallel()

	opts, err := redisdial.Options(redisConn(t, `addresses: ["a:1"], poolSize: 4, client: {minIdleConns: 2, `+
		`ReadOnly: true, routeByLatency: true, connMaxIdleTime: 90s, clientName: sem, protocol: 3, `+
		`autoPipelineOptions: {maxBatchSize: 10}, maxRedirects: 5}`).Redis, bootstrap.LoadOptions{})
	require.NoError(t, err)

	assert.Equal(t, 2, opts.MinIdleConns)
	assert.True(t, opts.ReadOnly)
	assert.True(t, opts.RouteByLatency)
	assert.Equal(t, 90*time.Second, opts.ConnMaxIdleTime)
	assert.Equal(t, "sem", opts.ClientName)
	assert.Equal(t, 3, opts.Protocol)
	assert.Equal(t, 5, opts.MaxRedirects)
	require.NotNil(t, opts.AutoPipelineOptions)
	assert.Equal(t, 10, opts.AutoPipelineOptions.MaxBatchSize)
	assert.Equal(t, 4, opts.PoolSize, "the typed settings stay")
	assert.True(t, opts.ContextTimeoutEnabled)
}

// A key that the connection has a setting for, a credential, a field YAML cannot carry, an unknown key and a wrong
// type are refused with the path of the key.
func TestOptions_ClientSectionRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		client  string
		wantErr string
	}{
		{"addresses", `addrs: ["x:1"]`, "client.addrs: invalid client setting: refused: use addresses"},
		{"db", `DB: 1`, "refused: use db"},
		{"cluster", `isClusterMode: true`, "refused: use cluster"},
		{"username", `username: u`, "refused: use username"},
		{
			"password",
			`password: hunter2`,
			"client.password: invalid client setting: refused: a secret is never written inline",
		},
		{"sentinel password", `sentinelPassword: hunter2`, "refused: sentinel credentials are not supported"},
		{
			"credentials provider",
			`credentialsProvider: x`,
			"client.credentialsProvider: invalid client setting: refused",
		},
		{"tls", `tlsConfig: {}`, "refused: use tls"},
		{"pool size", `poolSize: 3`, "refused: use poolSize"},
		{"max retries", `maxRetries: 3`, "refused: use maxRetries"},
		{"timeouts", `readTimeout: 3s`, "refused: use timeouts.read"},
		{"context timeout", `contextTimeoutEnabled: false`, "refused: fixed by the relay"},
		{"function", `dialer: x`, "cannot be set from YAML (func)"},
		{"unknown key", `minIdleConn: 1`, "unknown key; the nearest names are minIdleConns"},
		{"wrong type", `minIdleConns: "2"`, "client.minIdleConns: invalid client setting: expected an integer"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts, err := redisdial.Options(
				redisConn(t, `addresses: ["a:1"], client: {`+tt.client+`}`).Redis, bootstrap.LoadOptions{},
			)
			require.ErrorIs(t, err, optyaml.ErrSetting)
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), "hunter2")
			assert.Nil(t, opts)
		})
	}
}

// A library upgrade that adds a field with a credential-like name fails here until the field is classified.
func TestClientPolicy_ClassifiesEveryCredentialField(t *testing.T) {
	t.Parallel()

	unclassified, stale := optyaml.Unclassified(reflect.TypeFor[redis.UniversalOptions](), redisdial.ClientPolicy())

	assert.Empty(t, unclassified, "classify these fields of redis.UniversalOptions: refuse them or review them safe")
	assert.Empty(t, stale, "these entries of the policy name no field of redis.UniversalOptions any more")
}

// Two connections of one file keep their own client settings.
func TestOptions_ConnectionsAreIndependent(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(`version: 2
connections:
  a: {type: redis, addresses: ["a:1"], client: {minIdleConns: 2, readOnly: true}}
  b: {type: redis, addresses: ["a:1"], client: {minIdleConns: 7}}
  c: {type: redis, addresses: ["a:1"]}
`), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	one, err := redisdial.Options(cfg.Connections["a"].Redis, bootstrap.LoadOptions{})
	require.NoError(t, err)

	two, err := redisdial.Options(cfg.Connections["b"].Redis, bootstrap.LoadOptions{})
	require.NoError(t, err)

	none, err := redisdial.Options(cfg.Connections["c"].Redis, bootstrap.LoadOptions{})
	require.NoError(t, err)

	assert.Equal(t, []int{2, 7, 0}, []int{one.MinIdleConns, two.MinIdleConns, none.MinIdleConns})
	assert.Equal(t, []bool{true, false, false}, []bool{one.ReadOnly, two.ReadOnly, none.ReadOnly})
}

// NewClient and the plan dial through the same options, so a bad client section stops both, with its path.
func TestNewClient_ClientSectionError(t *testing.T) {
	t.Parallel()

	conn := redisConn(t, `addresses: ["secret-host:1"], client: {bogus: 1}`)

	_, err := redisdial.NewClient(conn.Redis, bootstrap.LoadOptions{}, tracing.Providers{})
	require.ErrorIs(t, err, optyaml.ErrSetting)
	require.ErrorContains(t, err, "client.bogus")

	_, err = redisdial.New().Plan(conn, segmentstore.Env{}).Dial(t.Context())
	require.ErrorIs(t, err, optyaml.ErrSetting)
	assert.NotContains(t, err.Error(), "secret-host")
}
