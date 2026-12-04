package bootstrap_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	bbDocHead         = "version: 2\nconnections:\n  bb:\n    type: bitbucket\n"
	bbSlug            = "    repositorySlug: acme/flags\n"
	bbPathSlug        = "connections.bb.repositorySlug"
	bbPathFlagsPrefix = "flags.sources[0].prefix"
)

func TestBitbucketConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest bitbucket connection", doc: bbDocHead + bbSlug},
		{
			name: "bitbucket: all the settings",
			doc: bbDocHead + bbSlug + "    branch: release\n    bitbucketToken: {fromEnv: TOKEN}\n" +
				"    endpoint: https://example.com/bitbucket\n    maxRequestsPerSecond: 2\n" +
				"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
				"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n",
		},
		{
			name: "bitbucket: a loopback endpoint in cleartext",
			doc:  bbDocHead + bbSlug + "    endpoint: http://127.0.0.1:8080\n",
		},
		{name: "bitbucket: no slug", doc: bbDocHead, wantErr: bootstrap.ErrMissingValue, wantPath: bbPathSlug},
		{
			name: "a slug without a repository", doc: bbDocHead + "    repositorySlug: acme\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: bbPathSlug,
		},
		{
			name: "a third part", doc: bbDocHead + "    repositorySlug: acme/team/flags\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: bbPathSlug,
		},
		{
			name: "an empty part", doc: bbDocHead + "    repositorySlug: acme//flags\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: bbPathSlug,
		},
		{
			name: "a slug that leaves the repository", doc: bbDocHead + "    repositorySlug: acme/../flags\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: bbPathSlug,
		},
		{
			name:    "bitbucket: an endpoint in cleartext",
			doc:     bbDocHead + bbSlug + "    endpoint: http://bitbucket.example.com\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.bb.endpoint",
		},
		{
			name:    "an endpoint with a token in its user-info",
			doc:     bbDocHead + bbSlug + "    endpoint: https://u:CANARY@bitbucket.example.com\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.bb.endpoint",
		},
		{
			name: "bitbucket: an inline token", doc: bbDocHead + bbSlug + "    bitbucketToken: CANARY\n",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.bb.bitbucketToken",
		},
		{
			name:     "bitbucket: a TLS version that does not exist",
			doc:      bbDocHead + bbSlug + "    tls: {minVersion: \"1.1\"}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.bb.tls.minVersion",
		},
		{
			name:     "bitbucket: a connect timeout above the request timeout",
			doc:      bbDocHead + bbSlug + "    timeouts: {connect: 10s, request: 5s}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.bb.timeouts.connect",
		},
		{
			name: "the key of another kind", doc: bbDocHead + bbSlug + "    githubToken: {fromEnv: T}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.bb.githubToken",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.TypeBitbucket, cfg.Connections["bb"].Type())

				return
			}

			require.ErrorIs(t, err, tt.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tt.wantPath, perr.Path)
			assert.NotContains(t, err.Error(), "CANARY", "no message repeats a value")
		})
	}
}

func TestBitbucketConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(bbDocHead+bbSlug), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conn := cfg.Connections["bb"].Cloud.Bitbucket
	require.NotNil(t, conn)

	assert.Equal(t, "main", conn.Branch)
	assert.Empty(t, conn.Endpoint, "bitbucket.org is the default of the store")
	assert.False(t, conn.BitbucketToken.IsSet())
	assert.Equal(t, bootstrap.TLSVersion12, conn.TLS.MinVersion)
	assert.Equal(t, 30*time.Second, time.Duration(*conn.Timeouts.Request))
	assert.True(t, cfg.Connections["bb"].KeyOnly())
}

// The token is a reference in every printed or encoded form, and an inline one (allowed in a test) is the marker.
func TestBitbucketConnection_DumpsShowReferencesOnly(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse(
		[]byte(bbDocHead+bbSlug+"    bitbucketToken: "+canaryToken+"\n"), nil, options(nil, nil, true),
	)
	require.NoError(t, err)

	asJSON, err := jsonv2.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	conn := cfg.Connections["bb"]

	for name, out := range map[string]string{
		"bitbucket as json": string(asJSON), "bitbucket as yaml": string(asYAML), fmtPlus: fmt.Sprintf(fmtPlus, conn),
		fmtGo: fmt.Sprintf(fmtGo, conn.Cloud.Bitbucket.BitbucketToken), "%v": fmt.Sprintf("%v", conn.Cloud.Bitbucket),
	} {
		assert.NotContains(t, out, "CANARY", name)
	}
}

// A bitbucket connection names its flag set files and flag files by key, and takes the request limit.
func TestFlagSources_BitbucketConnections(t *testing.T) {
	t.Parallel()

	const (
		repo = "  bb: {type: bitbucket, repositorySlug: acme/flags, maxRequestsPerSecond: 3}\n"
		head = "version: 2\nconnections:\n"
	)

	for name, doc := range map[string]string{
		"bitbucket flag set files": head + repo + "flagSets:\n  sources:\n    - {connection: bb, key: sets/a.yaml}\n",
		"bitbucket flag files":     head + repo + "flags:\n  sources:\n    - {connection: bb, key: flags/a.toml}\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.InDelta(t, 3, cfg.Connections["bb"].MaxRequestsPerSecond(), 0)
		})
	}

	runParseErrors(t, []parseErrorCase{
		{
			name:    "a prefix cannot be listed on a bitbucket connection",
			doc:     head + repo + "flagSets:\n  sources:\n    - {connection: bb, prefix: sets/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: ghPathPrefix, wantLine: 6,
		},
		{
			name:    "bitbucket: a prefix in the flags section",
			doc:     head + repo + "flags:\n  sources:\n    - {connection: bb, prefix: flags/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: bbPathFlagsPrefix, wantLine: 6,
		},
	})
}
