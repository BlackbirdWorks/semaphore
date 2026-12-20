package valkeydial_test

import (
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

// oneAddress is the address of the connections of these tests.
const oneAddress = `addresses: ["a:1"]`

// The client section reaches the valkey-go options that the dialer builds, next to the typed settings.
func TestClientOption_ClientSection(t *testing.T) {
	t.Parallel()

	secrets := bootstrap.LoadOptions{
		LookupEnv:          dialtest.SecretEnv,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	tests := []struct {
		want func(t *testing.T, opt *valkey.ClientOption)
		name string
		body string
	}{
		{
			name: "the settings of the section, in both spellings",
			body: oneAddress + `, db: 4, client: {blockingPoolSize: 9, MaxFlushDelay: 20us, ` +
				`ringScaleEachConn: 9, clientName: sem, dialer: {keepAlive: 7s}, ` +
				`clusterOption: {maxMovedRedirections: 5}, clientSetInfo: [a, b]}`,
			want: func(t *testing.T, opt *valkey.ClientOption) {
				t.Helper()
				assert.True(t, opt.DisableCache, "preset, not settable")
				assert.Equal(t, 9, opt.BlockingPoolSize)
				assert.Equal(t, 20*time.Microsecond, opt.MaxFlushDelay)
				assert.Equal(t, 9, opt.RingScaleEachConn)
				assert.Equal(t, 4, opt.SelectDB, "the typed db")
				assert.Equal(t, "sem", opt.ClientName)
				assert.Equal(t, 7*time.Second, opt.Dialer.KeepAlive)
				assert.Equal(t, 5, opt.ClusterOption.MaxMovedRedirections)
				assert.Equal(t, []string{"a", "b"}, opt.ClientSetInfo)
				assert.Equal(t, []string{"a:1"}, opt.InitAddress, "the typed settings stay")
				assert.False(t, opt.AlwaysPipelining, "pipelining is auto by default")
			},
		},
		{
			name: "no client section keeps the defaults",
			body: oneAddress,
			want: func(t *testing.T, opt *valkey.ClientOption) {
				t.Helper()
				assert.True(t, opt.DisableCache)
				assert.Zero(t, opt.BlockingPoolSize)
			},
		},
		{
			name: "pipelining always beside a client setting",
			body: oneAddress + `, pipelining: always, client: {disableAutoPipelining: true}`,
			want: func(t *testing.T, opt *valkey.ClientOption) {
				t.Helper()
				assert.True(t, opt.AlwaysPipelining)
				assert.True(t, opt.DisableAutoPipelining)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opt, _, err := valkeydial.ClientOption(valkeyConn(t, tt.body).Valkey, secrets)
			require.NoError(t, err)
			tt.want(t, &opt)
		})
	}
}

// A key that the connection has a setting for, a credential, a field YAML cannot carry, an unknown key and a wrong
// type are refused with the path of the key.
func TestClientOption_ClientSectionRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		client  string
		wantErr string
	}{
		{"address", `InitAddress: ["x:1"]`, "client.InitAddress: invalid client setting: refused: use addresses"},
		{"username", `username: u`, "client.username: invalid client setting: refused: use username"},
		{
			"password",
			`Password: hunter2`,
			"client.Password: invalid client setting: refused: a secret is never written inline",
		},
		{"credentials function", `authCredentialsFn: x`, "client.authCredentialsFn: invalid client setting: refused"},
		{"tls", `tlsConfig: {}`, "client.tlsConfig: invalid client setting: refused: use tls"},
		{"pipelining", `alwaysPipelining: true`, "refused: use pipelining"},
		{"blocking pipeline", `blockingPipeline: 3`, "refused: use blockingPipeline"},
		{"retry", `disableRetry: false`, "refused: use retry"},
		{"disable cache", `disableCache: false`, "refused: the relay presets it"},
		{"retry delay", `retryDelay: 1s`, "refused: the relay bounds the retry of a server that is loading"},
		{"single client", `forceSingleClient: true`, "refused: use forceSingleClient"},
		{"io timeout", `connWriteTimeout: 2s`, "refused: use timeouts.io"},
		{
			"connect timeout",
			`dialer: {timeout: 2s}`,
			"client.dialer.timeout: invalid client setting: refused: use timeouts.connect",
		},
		{
			"sentinel password",
			`sentinel: {password: x}`,
			"client.sentinel: invalid client setting: refused: the master and the sentinels change where",
		},
		{
			"sentinel master",
			`Sentinel: {MasterSet: m}`,
			"client.Sentinel: invalid client setting: refused: the master and the sentinels change where",
		},
		{
			"standalone replicas",
			`standalone: {replicaAddress: ["r:1"]}`,
			"client.standalone: invalid client setting: refused",
		},
		{"replica only", `replicaOnly: true`, "refused: replica reads can deliver an older flag state"},
		{
			"replica function",
			`sendToReplicas: x`,
			"client.sendToReplicas: invalid client setting: refused: replica reads",
		},
		{"database", `selectDB: 2`, "refused: use db"},
		{
			"ring too large",
			`ringScaleEachConn: 64`,
			"client.ringScaleEachConn: invalid client setting: expected an integer from 8 to 14",
		},
		{"ring too small", `ringScaleEachConn: 7`, "expected an integer from 8 to 14"},
		{
			"multiplex too large",
			`pipelineMultiplex: 5`,
			"client.pipelineMultiplex: invalid client setting: expected an integer from 0 to 4",
		},
		{"buffer too large", `readBufferEachConn: 1000000000`, "expected an integer from 1024 to 1048576"},
		{
			"lifetime too short",
			`connLifetime: 1ns`,
			"client.connLifetime: invalid client setting: expected a duration from 1s to 24h0m0s",
		},
		{"same field twice", `maxFlushDelay: 1s, MaxFlushDelay: 2s`, `names the same field as "MaxFlushDelay"`},
		{"function", `onInvalidations: x`, "cannot be set from YAML (func)"},
		{"unknown key", `maxFlushDelayy: 1s`, "unknown key; the nearest names are maxFlushDelay"},
		{"wrong type", `maxFlushDelay: 5`, "client.maxFlushDelay: invalid client setting: expected a duration"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := valkeydial.ClientOption(
				valkeyConn(t, oneAddress+`, client: {`+tt.client+`}`).Valkey, bootstrap.LoadOptions{
					LookupEnv:          nil,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				},
			)
			require.ErrorIs(t, err, optyaml.ErrSetting)
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), "hunter2")
		})
	}
}

// A library upgrade that adds a field with a credential-like name fails here until the field is classified.
func TestClientPolicy_ClassifiesEveryCredentialField(t *testing.T) {
	t.Parallel()

	unclassified, stale := optyaml.Unclassified(reflect.TypeFor[valkey.ClientOption](), valkeydial.ClientPolicy())

	assert.Empty(t, unclassified, "classify these fields of valkey.ClientOption: refuse them or review them safe")
	assert.Empty(t, stale, "these entries of the policy name no field of valkey.ClientOption any more")
}

// Two connections of one file keep their own client settings, whoever uses them.
func TestClientOption_ConnectionsAreIndependent(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(`version: 2
connections:
  flags: {type: valkey, addresses: ["a:1"], client: {maxFlushDelay: 20us, clientName: flags}}
  direct: {type: valkey, addresses: ["a:1"], pipelining: always, client: {disableAutoPipelining: true}}
  plain: {type: valkey, addresses: ["a:1"]}
`), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	flags, _, err := valkeydial.ClientOption(cfg.Connections["flags"].Valkey, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	direct, _, err := valkeydial.ClientOption(cfg.Connections["direct"].Valkey, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	plain, _, err := valkeydial.ClientOption(cfg.Connections["plain"].Valkey, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	assert.Equal(t, 20*time.Microsecond, flags.MaxFlushDelay)
	assert.Equal(t, "flags", flags.ClientName)
	assert.False(t, flags.DisableAutoPipelining)
	assert.False(t, flags.AlwaysPipelining)
	assert.True(t, direct.DisableAutoPipelining)
	assert.True(t, direct.AlwaysPipelining)
	assert.Zero(t, direct.MaxFlushDelay)
	assert.Empty(t, direct.ClientName)
	assert.Zero(t, plain.MaxFlushDelay)
	assert.False(t, plain.DisableAutoPipelining)
}

// The dialer of a plan builds its client from the same options, so a bad client section stops the dial and shows its
// path, and no address.
func TestPlan_ClientSectionError(t *testing.T) {
	t.Parallel()

	plan := valkeydial.New().
		Plan(valkeyConn(t, `addresses: ["secret-host:1"], client: {bogus: 1}`), &segmentstore.Env{})

	_, err := plan.Dial(t.Context())
	require.ErrorIs(t, err, optyaml.ErrSetting)
	require.ErrorContains(t, err, "client.bogus")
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

	policy := valkeydial.ClientPolicy()

	unbounded, stale := optyaml.Unbounded(reflect.TypeFor[valkey.ClientOption](), policy)
	assert.Empty(t, unbounded, "give these numeric fields a range in ClientPolicy")
	assert.Empty(t, stale, "these ranges name no numeric field")

	for _, path := range slices.Sorted(maps.Keys(policy.Bounds)) {
		bound := policy.Bounds[path]

		for name, value := range map[string]int64{"minimum": bound.Min, "maximum": bound.Max} {
			t.Run(path+" "+name, func(t *testing.T) {
				t.Parallel()

				stub := dialtest.StartStub(t, nil, nil)
				conn := valkeyConn(t, `addresses: ["`+stub.Address()+`"], forceSingleClient: true, client: `+
					clientSection(t, reflect.TypeFor[valkey.ClientOption](), path, value))

				handle, err := valkeydial.New().Plan(conn, &segmentstore.Env{}).Dial(t.Context())
				require.NoError(t, err)
				require.NoError(t, handle.Close())
			})
		}
	}
}
