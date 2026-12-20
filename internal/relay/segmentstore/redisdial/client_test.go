package redisdial_test

import (
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The client section reaches the go-redis options that the dialer builds, next to the typed settings of the connection.
func TestOptions_ClientSection(t *testing.T) {
	t.Parallel()

	opts, err := redisdial.Options(redisConn(t, `addresses: ["a:1"], poolSize: 4, client: {minIdleConns: 2, `+
		`connMaxIdleTime: 90s, clientName: sem, protocol: 3, maxRedirects: 5, poolTimeout: 2s, `+
		`failingTimeoutSeconds: 20}`).Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	assert.Equal(t, 2, opts.MinIdleConns)
	assert.Equal(t, 2*time.Second, opts.PoolTimeout)
	assert.Equal(t, 20, opts.FailingTimeoutSeconds)
	assert.Equal(t, 90*time.Second, opts.ConnMaxIdleTime)
	assert.Equal(t, "sem", opts.ClientName)
	assert.Equal(t, 3, opts.Protocol)
	assert.Equal(t, 5, opts.MaxRedirects)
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
		{"sentinel password", `sentinelPassword: hunter2`, "refused: the master and the sentinels change where"},
		{"sentinel user", `sentinelUsername: u`, "refused: the master and the sentinels change where"},
		{
			"master name",
			`masterName: m`,
			"client.masterName: invalid client setting: refused: the master and the sentinels change where",
		},
		{
			"maintenance notifications",
			`maintNotificationsConfig: {}`,
			"refused: the server could hand the client another endpoint",
		},
		{"read only", `readOnly: true`, "refused: replica reads can deliver an older flag state"},
		{"route by latency", `routeByLatency: true`, "refused: replica reads"},
		{"route randomly", `routeRandomly: true`, "refused: replica reads"},
		{"client side cache", `clientSideCacheConfig: {}`, "refused: a client-side cache can serve a value older"},
		{"auto pipeline", `autoPipelineOptions: {}`, "refused: its sizes are not bounded"},
		{
			"min idle too large",
			`minIdleConns: 100000`,
			"client.minIdleConns: invalid client setting: expected an integer from 0 to 64",
		},
		{"buffer too large", `readBufferSize: 1000000000`, "expected an integer from 1024 to 1048576"},
		{"same field twice", `minIdleConns: 1, MinIdleConns: 2`, `names the same field as "MinIdleConns"`},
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
				redisConn(t, `addresses: ["a:1"], client: {`+tt.client+`}`).Redis, bootstrap.LoadOptions{
					LookupEnv:          nil,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				},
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
  a: {type: redis, addresses: ["a:1"], client: {minIdleConns: 2, clientName: one}}
  b: {type: redis, addresses: ["a:1"], client: {minIdleConns: 7}}
  c: {type: redis, addresses: ["a:1"]}
`), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	one, err := redisdial.Options(cfg.Connections["a"].Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	two, err := redisdial.Options(cfg.Connections["b"].Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	none, err := redisdial.Options(cfg.Connections["c"].Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	assert.Equal(t, []int{2, 7, 0}, []int{one.MinIdleConns, two.MinIdleConns, none.MinIdleConns})
	assert.Equal(t, []string{"one", "", ""}, []string{one.ClientName, two.ClientName, none.ClientName})
}

// NewClient and the plan dial through the same options, so a bad client section stops both, with its path.
func TestNewClient_ClientSectionError(t *testing.T) {
	t.Parallel()

	conn := redisConn(t, `addresses: ["secret-host:1"], client: {bogus: 1}`)

	_, err := redisdial.NewClient(conn.Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{})
	require.ErrorIs(t, err, optyaml.ErrSetting)
	require.ErrorContains(t, err, "client.bogus")

	_, err = redisdial.New().Plan(conn, &segmentstore.Env{}).Dial(t.Context())
	require.ErrorIs(t, err, optyaml.ErrSetting)
	assert.NotContains(t, err.Error(), "secret-host")
}

// clientSection is a client section with one key set to a value: a nested mapping for a dotted path, and a duration
// as the string that the section takes.
func clientSection(t *testing.T, typ reflect.Type, path string, value int64) string {
	t.Helper()

	head, rest, nested := strings.Cut(path, ".")

	field, ok := typ.FieldByName(head)
	require.True(t, ok, path)

	switch {
	case nested:
		elem := field.Type
		for elem.Kind() == reflect.Pointer {
			elem = elem.Elem()
		}

		return "{" + head + ": " + clientSection(t, elem, rest, value) + "}"
	case field.Type == reflect.TypeFor[time.Duration]():
		return "{" + head + ": " + time.Duration(value).String() + "}"
	}

	return "{" + head + ": " + strconv.FormatInt(value, 10) + "}"
}

// No number that the section accepts crashes the client: every numeric key is bounded, and a client dials a server
// with the smallest and the largest value of every range.
func TestClientPolicy_BoundsAreSafe(t *testing.T) {
	t.Parallel()

	policy := redisdial.ClientPolicy()

	unbounded, stale := optyaml.Unbounded(reflect.TypeFor[redis.UniversalOptions](), policy)
	assert.Empty(t, unbounded, "give these numeric fields a range in ClientPolicy")
	assert.Empty(t, stale, "these ranges name no numeric field")

	for _, path := range slices.Sorted(maps.Keys(policy.Bounds)) {
		bound := policy.Bounds[path]

		for name, value := range map[string]int64{"minimum": bound.Min, "maximum": bound.Max} {
			t.Run(path+" "+name, func(t *testing.T) {
				t.Parallel()

				stub := dialtest.StartStub(t, nil, nil)
				conn := redisConn(t, `addresses: ["`+stub.Address()+`"], client: `+
					clientSection(t, reflect.TypeFor[redis.UniversalOptions](), path, value))

				handle, err := redisdial.New().Plan(conn, &segmentstore.Env{}).Dial(t.Context())
				require.NoError(t, err)
				require.NoError(t, handle.Close())
			})
		}
	}
}
