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
	glDocHead         = "version: 2\nconnections:\n  gl:\n    type: gitlab\n"
	glSlug            = "    repositorySlug: acme/flags\n"
	glPathSlug        = "connections.gl.repositorySlug"
	glPathFlagsPrefix = "flags.sources[0].prefix"
)

func TestGitLabConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest gitlab connection", doc: glDocHead + glSlug},
		{name: "nested groups", doc: glDocHead + "    repositorySlug: acme/team/sub/flags\n"},
		{name: "a numeric project ID", doc: glDocHead + "    repositorySlug: \"12345\"\n"},
		{
			name: "all the settings",
			doc: glDocHead + glSlug + "    branch: release\n    gitlabToken: {fromEnv: TOKEN}\n" +
				"    endpoint: https://example.com/gitlab\n    maxRequestsPerSecond: 2\n" +
				"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
				"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n",
		},
		{name: "a loopback endpoint in cleartext", doc: glDocHead + glSlug + "    endpoint: http://127.0.0.1:8080\n"},
		{name: "no slug", doc: glDocHead, wantErr: bootstrap.ErrMissingValue, wantPath: glPathSlug},
		{
			name: "a slug without a project", doc: glDocHead + "    repositorySlug: acme\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: glPathSlug,
		},
		{
			name: "an empty part", doc: glDocHead + "    repositorySlug: acme//flags\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: glPathSlug,
		},
		{
			name: "a slug that leaves the project", doc: glDocHead + "    repositorySlug: acme/../flags\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: glPathSlug,
		},
		{
			name:    "an endpoint in cleartext",
			doc:     glDocHead + glSlug + "    endpoint: http://gitlab.example.com\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.gl.endpoint",
		},
		{
			name:    "an endpoint with a token in its user-info",
			doc:     glDocHead + glSlug + "    endpoint: https://u:CANARY@gitlab.example.com\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.gl.endpoint",
		},
		{
			name: "an inline token", doc: glDocHead + glSlug + "    gitlabToken: CANARY\n",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.gl.gitlabToken",
		},
		{
			name:     "gitlab: a TLS version that does not exist",
			doc:      glDocHead + glSlug + "    tls: {minVersion: \"1.1\"}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.gl.tls.minVersion",
		},
		{
			name:     "gitlab: a connect timeout above the request timeout",
			doc:      glDocHead + glSlug + "    timeouts: {connect: 10s, request: 5s}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.gl.timeouts.connect",
		},
		{
			name: "the key of another kind", doc: glDocHead + glSlug + "    githubToken: {fromEnv: T}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.gl.githubToken",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.TypeGitLab, cfg.Connections["gl"].Type())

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

func TestGitLabConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(glDocHead+glSlug), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conn := cfg.Connections["gl"].Cloud.GitLab
	require.NotNil(t, conn)

	assert.Equal(t, "main", conn.Branch)
	assert.Empty(t, conn.Endpoint, "gitlab.com is the default of the store")
	assert.False(t, conn.GitlabToken.IsSet())
	assert.Equal(t, bootstrap.TLSVersion12, conn.TLS.MinVersion)
	assert.Equal(t, 30*time.Second, time.Duration(*conn.Timeouts.Request))
	assert.True(t, cfg.Connections["gl"].KeyOnly())
}

// The token is a reference in every printed or encoded form, and an inline one (allowed in a test) is the marker.
func TestGitLabConnection_DumpsShowReferencesOnly(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse(
		[]byte(glDocHead+glSlug+"    gitlabToken: "+canaryToken+"\n"), nil, options(nil, nil, true),
	)
	require.NoError(t, err)

	asJSON, err := jsonv2.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	conn := cfg.Connections["gl"]

	for name, out := range map[string]string{
		"gitlab as json": string(asJSON), "gitlab as yaml": string(asYAML), fmtPlus: fmt.Sprintf(fmtPlus, conn),
		fmtGo: fmt.Sprintf(fmtGo, conn.Cloud.GitLab.GitlabToken), "%v": fmt.Sprintf("%v", conn.Cloud.GitLab),
	} {
		assert.NotContains(t, out, "CANARY", name)
	}
}

// A gitlab connection names its flag set files and flag files by key, and takes the request limit.
func TestFlagSources_GitLabConnections(t *testing.T) {
	t.Parallel()

	const (
		repo = "  gl: {type: gitlab, repositorySlug: acme/flags, maxRequestsPerSecond: 3}\n"
		head = "version: 2\nconnections:\n"
	)

	for name, doc := range map[string]string{
		"gitlab flag set files": head + repo + "flagSets:\n  sources:\n    - {connection: gl, key: sets/a.yaml}\n",
		"gitlab flag files":     head + repo + "flags:\n  sources:\n    - {connection: gl, key: flags/a.toml}\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.InDelta(t, 3, cfg.Connections["gl"].MaxRequestsPerSecond(), 0)
		})
	}

	runParseErrors(t, []parseErrorCase{
		{
			name:    "a prefix cannot be listed on a gitlab connection",
			doc:     head + repo + "flagSets:\n  sources:\n    - {connection: gl, prefix: sets/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: ghPathPrefix, wantLine: 6,
		},
		{
			name:    "a prefix in the flags section",
			doc:     head + repo + "flags:\n  sources:\n    - {connection: gl, prefix: flags/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: glPathFlagsPrefix, wantLine: 6,
		},
	})
}
