package valkeydial_test

import (
	"reflect"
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

	secrets := bootstrap.LoadOptions{LookupEnv: dialtest.SecretEnv}

	tests := []struct {
		want func(t *testing.T, opt *valkey.ClientOption)
		name string
		body string
	}{
		{
			name: "the settings of the section, in both spellings",
			body: oneAddress + `, client: {DisableCache: false, blockingPoolSize: 9, MaxFlushDelay: 20us, ` +
				`ringScaleEachConn: 3, selectDB: 4, clientName: sem, dialer: {keepAlive: 7s}, ` +
				`standalone: {replicaAddress: ["r:1"]}, clientSetInfo: [a, b]}`,
			want: func(t *testing.T, opt *valkey.ClientOption) {
				t.Helper()
				assert.False(t, opt.DisableCache)
				assert.Equal(t, 9, opt.BlockingPoolSize)
				assert.Equal(t, 20*time.Microsecond, opt.MaxFlushDelay)
				assert.Equal(t, 3, opt.RingScaleEachConn)
				assert.Equal(t, 4, opt.SelectDB)
				assert.Equal(t, "sem", opt.ClientName)
				assert.Equal(t, 7*time.Second, opt.Dialer.KeepAlive)
				assert.Equal(t, []string{"r:1"}, opt.Standalone.ReplicaAddress)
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
			"client.sentinel.password: invalid client setting: refused: sentinel",
		},
		{"function", `sendToReplicas: x`, "cannot be set from YAML (func)"},
		{"unknown key", `maxFlushDelayy: 1s`, "unknown key; the nearest names are maxFlushDelay"},
		{"wrong type", `maxFlushDelay: 5`, "client.maxFlushDelay: invalid client setting: expected a duration"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := valkeydial.ClientOption(
				valkeyConn(t, oneAddress+`, client: {`+tt.client+`}`).Valkey, bootstrap.LoadOptions{},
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
`), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	flags, _, err := valkeydial.ClientOption(cfg.Connections["flags"].Valkey, bootstrap.LoadOptions{})
	require.NoError(t, err)

	direct, _, err := valkeydial.ClientOption(cfg.Connections["direct"].Valkey, bootstrap.LoadOptions{})
	require.NoError(t, err)

	plain, _, err := valkeydial.ClientOption(cfg.Connections["plain"].Valkey, bootstrap.LoadOptions{})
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

	plan := valkeydial.New().Plan(valkeyConn(t, `addresses: ["secret-host:1"], client: {bogus: 1}`), segmentstore.Env{})

	_, err := plan.Dial(t.Context())
	require.ErrorIs(t, err, optyaml.ErrSetting)
	require.ErrorContains(t, err, "client.bogus")
	assert.NotContains(t, err.Error(), "secret-host")
}
