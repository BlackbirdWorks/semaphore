package bootstrap_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	// sentinelBody is a valid sentinel setting.
	pathSentinelAddress = "connections.c.sentinel.addresses[0]"
	sentinelBody        = "sentinel: {masterName: mymaster, addresses: [\"s1:26379\", \"s2:26379\", \"s3:26379\"]}"
)

// The sentinel setting of a redis and a valkey connection: the rules of the typed setting, each with the path of the
// key that breaks it.
func TestStoreSentinel_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		body     string
		wantPath string
	}{
		{name: "the full sentinel setting", body: "db: 2, " + sentinelBody[:len(sentinelBody)-1] +
			", username: u, password: {fromEnv: SENTINEL_PASSWORD}}, password: {fromEnv: DATA_PASSWORD}, tls: {enable: true}"},
		{name: "the master name and the addresses only", body: sentinelBody},
		{name: "one sentinel", body: "sentinel: {masterName: m, addresses: [\"s:1\"]}"},
		{name: "an ipv6 sentinel", body: "sentinel: {masterName: m, addresses: [\"[::1]:26379\"]}"},
		{
			name: "sentinel and addresses", body: sentinelBody + ", addresses: [\"h:1\"]",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "connections.c.addresses",
		},
		{
			name: "no master name", body: "sentinel: {addresses: [\"s:1\"]}",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.c.sentinel.masterName",
		},
		{
			name: "a master name with white space", body: "sentinel: {masterName: \"my master\", addresses: [\"s:1\"]}",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.c.sentinel.masterName",
		},
		{
			name: "no sentinel address", body: "sentinel: {masterName: m}",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.c.sentinel.addresses",
		},
		{
			name: "an empty sentinel list", body: "sentinel: {masterName: m, addresses: []}",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.c.sentinel.addresses",
		},
		{
			name: "a sentinel address without a port", body: "sentinel: {masterName: m, addresses: [\"s\"]}",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSentinelAddress,
		},
		{
			name: "a sentinel address with a login", body: "sentinel: {masterName: m, addresses: [\"u:p@s:1\"]}",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSentinelAddress,
		},
		{
			name: "a sentinel address with white space", body: "sentinel: {masterName: m, addresses: [\"s :1\"]}",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSentinelAddress,
		},
		{
			name: "a sentinel port out of range", body: "sentinel: {masterName: m, addresses: [\"s:70000\"]}",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSentinelAddress,
		},
		{
			name:    "a sentinel address twice",
			body:    "sentinel: {masterName: m, addresses: [\"s:1\", \"s:1\"]}",
			wantErr: bootstrap.ErrDuplicateName, wantPath: "connections.c.sentinel.addresses[1]",
		},
		{
			name:    "an inline sentinel password",
			body:    "sentinel: {masterName: m, addresses: [\"s:1\"], password: hunter2}",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.c.sentinel.password",
		},
		{
			name:    "a bad variable name of the sentinel password",
			body:    "sentinel: {masterName: m, addresses: [\"s:1\"], password: {fromEnv: \"a b\"}}",
			wantErr: bootstrap.ErrInvalidSecret, wantPath: "connections.c.sentinel.password.fromEnv",
		},
		{
			name: "neither sentinel nor addresses", body: "db: 1",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.c.addresses",
		},
		{
			name: "a database number with sentinel is allowed", body: sentinelBody + ", db: 3",
		},
		{
			name: "a negative database number", body: sentinelBody + ", db: -1",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.c.db",
		},
	}

	for _, kind := range []string{bootstrap.TypeRedis, bootstrap.TypeValkey} {
		for _, tt := range tests {
			t.Run(kind+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				opts := options(envMap{"SENTINEL_PASSWORD": "x", "DATA_PASSWORD": "y"}, nil, false)
				doc := "version: 2\nconnections:\n  c: {type: " + kind + ", " + tt.body + "}\n"
				cfg, err := bootstrap.Parse([]byte(doc), nil, opts)

				if tt.wantErr == nil {
					require.NoError(t, err)

					return
				}

				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, cfg)

				got := findError(t, err, tt.wantErr, tt.wantPath)
				assert.Equal(t, tt.wantPath, got.Path)
			})
		}
	}
}

// Cluster and forceSingleClient say the opposite of a sentinel setting.
func TestStoreSentinel_Validate_Topology(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantPath string
	}{
		{
			name:     "redis cluster",
			doc:      "{type: redis, cluster: true, " + sentinelBody + "}",
			wantPath: "connections.c.cluster",
		},
		{
			name:     "valkey single client",
			doc:      "{type: valkey, forceSingleClient: true, " + sentinelBody + "}",
			wantPath: "connections.c.forceSingleClient",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  c: " + tt.doc + "\n"
			_, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.ErrorIs(t, err, bootstrap.ErrNotAllowed)

			got := findError(t, err, bootstrap.ErrNotAllowed, tt.wantPath)
			assert.Equal(t, tt.wantPath, got.Path)
		})
	}
}

// The effective configuration shows the master name and the sentinel addresses, and no password of either.
func TestStoreSentinel_Print(t *testing.T) {
	t.Parallel()

	const canary = "canary-sentinel-secret"

	opts := options(envMap{"DATA": canary, "SENT": canary}, nil, false)

	for _, kind := range []string{bootstrap.TypeRedis, bootstrap.TypeValkey} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  c: {type: " + kind + ", password: {fromEnv: DATA}, " +
				"sentinel: {masterName: mymaster, addresses: [\"s1:26379\"], username: u, password: {fromEnv: SENT}}}\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
			require.NoError(t, err)

			var out bytes.Buffer

			require.NoError(t, cfg.Print(&out))
			assert.Contains(t, out.String(), "masterName: mymaster")
			assert.Contains(t, out.String(), "s1:26379")
			assert.NotContains(t, out.String(), canary)
		})
	}
}
