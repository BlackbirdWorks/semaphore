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
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	ghDocHead    = "version: 2\nconnections:\n  gh:\n    type: github\n"
	ghSlug       = "    repositorySlug: acme/flags\n"
	ghApp        = "    appId: 1\n    installationId: 2\n    appPrivateKey: {fromEnv: KEY}\n"
	ghPathConn   = "connections.gh"
	ghPathSlug   = "connections.gh.repositorySlug"
	ghPathPrefix = "flagSets.sources[0].prefix"
)

func TestGitHubConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest", doc: ghDocHead + ghSlug},
		{
			name: "all the settings",
			doc: ghDocHead + ghSlug + "    branch: release\n    githubToken: {fromEnv: TOKEN}\n" +
				"    endpoint: https://github.example.com/api/v3\n    maxRequestsPerSecond: 2\n" +
				"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
				"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n",
		},
		{
			name: "the App settings",
			doc:  ghDocHead + ghSlug + ghApp,
		},
		{
			name:     "an inline App key",
			doc:      ghDocHead + ghSlug + "    appId: 1\n    installationId: 2\n    appPrivateKey: CANARY\n",
			wantErr:  bootstrap.ErrInlineSecret,
			wantPath: "connections.gh.appPrivateKey",
		},
		{
			name:     "a token and the App settings",
			doc:      ghDocHead + ghSlug + ghApp + "    githubToken: {fromEnv: TOKEN}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: ghPathConn,
		},
		{
			name: "an App without a key", doc: ghDocHead + ghSlug + "    appId: 1\n    installationId: 2\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathConn,
		},
		{
			name:     "an App without an installation",
			doc:      ghDocHead + ghSlug + "    appId: 1\n    appPrivateKey: {fromEnv: KEY}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: ghPathConn,
		},
		{
			name: "only a key", doc: ghDocHead + ghSlug + "    appPrivateKey: {fromFile: /run/key.pem}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathConn,
		},
		{
			name:     "a negative id",
			doc:      ghDocHead + ghSlug + "    appId: -1\n    installationId: 2\n    appPrivateKey: {fromEnv: KEY}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: ghPathConn,
		},
		{name: "a loopback endpoint in cleartext", doc: ghDocHead + ghSlug + "    endpoint: http://127.0.0.1:8080\n"},
		{name: "no slug", doc: ghDocHead, wantErr: bootstrap.ErrMissingValue, wantPath: ghPathSlug},
		{
			name: "a slug without a repository", doc: ghDocHead + "    repositorySlug: acme\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{
			name: "a slug with three parts", doc: ghDocHead + "    repositorySlug: a/b/c\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{
			name: "a current segment as owner", doc: ghDocHead + "    repositorySlug: ./repo\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{
			name: "a current segment as repo", doc: ghDocHead + "    repositorySlug: owner/.\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{
			name: "no repository after the slash", doc: ghDocHead + "    repositorySlug: owner/\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{
			name: "no owner before the slash", doc: ghDocHead + "    repositorySlug: /repo\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{
			name: "a third part", doc: ghDocHead + "    repositorySlug: owner/repo/extra\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{name: "dots, dashes and underscores", doc: ghDocHead + "    repositorySlug: my-org.io/flags.v2_x-y\n"},
		{
			name: "a slug that leaves the repository", doc: ghDocHead + "    repositorySlug: acme/..\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathSlug,
		},
		{
			name:    "an endpoint in cleartext",
			doc:     ghDocHead + ghSlug + "    endpoint: http://github.example.com/api/v3\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.gh.endpoint",
		},
		{
			name: "an endpoint with credentials",
			doc: ghDocHead + ghSlug + "    endpoint: https://u:" + testsecret.Decode(
				"Q0FOQVJZ",
			) + "@github.example.com\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.gh.endpoint",
		},
		{
			name: "an inline token", doc: ghDocHead + ghSlug + "    githubToken: CANARY\n",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.gh.githubToken",
		},
		{
			name:     "a token variable that is no name",
			doc:      ghDocHead + ghSlug + "    githubToken: {fromEnv: \"not a name\"}\n",
			wantErr:  bootstrap.ErrInvalidSecret,
			wantPath: "connections.gh.githubToken.fromEnv",
		},
		{
			name: "a TLS version that does not exist", doc: ghDocHead + ghSlug + "    tls: {minVersion: \"1.1\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.gh.tls.minVersion",
		},
		{
			name:     "a connect timeout above the request timeout",
			doc:      ghDocHead + ghSlug + "    timeouts: {connect: 10s, request: 5s}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.gh.timeouts.connect",
		},
		{
			name: "a url key", doc: ghDocHead + ghSlug + "    url: https://x.example\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.gh.url",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.TypeGitHub, cfg.Connections["gh"].Type())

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

func TestGitHubConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(ghDocHead+ghSlug), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["gh"].Cloud.GitHub
	require.NotNil(t, conn)

	assert.Equal(t, "main", conn.Branch)
	assert.Empty(t, conn.Endpoint, "the endpoint of github.com is the default of the store")
	assert.False(t, conn.GithubToken.IsSet())
	assert.Equal(t, bootstrap.TLSVersion12, conn.TLS.MinVersion)
	assert.Equal(t, 10*time.Second, time.Duration(*conn.Timeouts.Connect))
	assert.Equal(t, 20*time.Second, time.Duration(*conn.Timeouts.ResponseHeader))
	assert.Equal(t, 30*time.Second, time.Duration(*conn.Timeouts.Request))
	assert.True(t, cfg.Connections["gh"].KeyOnly())
}

// The token is a reference in every printed or encoded form, and an inline one (allowed in a test) is the marker.
func TestGitHubConnection_DumpsShowReferencesOnly(t *testing.T) {
	t.Parallel()

	doc := ghDocHead + ghSlug + "    githubToken: " + canaryToken() + "\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, true))
	require.NoError(t, err)

	asJSON, err := jsonv2.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	conn := cfg.Connections["gh"]

	for name, out := range map[string]string{
		"as json": string(asJSON), "as yaml": string(asYAML), fmtPlus: fmt.Sprintf(fmtPlus, conn),
		fmtGo: fmt.Sprintf(fmtGo, conn.Cloud.GitHub.GithubToken), "%v": fmt.Sprintf("%v", conn.Cloud.GitHub),
	} {
		assert.NotContains(t, out, "CANARY", name)
	}
}

// A github connection names its flag set files and flag files by key, like an http one.
func TestFlagSources_GitHubConnections(t *testing.T) {
	t.Parallel()

	const (
		repo   = "  gh: {type: github, repositorySlug: acme/flags, maxRequestsPerSecond: 3}\n"
		bucket = "  s: {type: s3, region: us-east-1, bucket: b}\n"
		head   = "version: 2\nconnections:\n"
	)

	for name, doc := range map[string]string{
		"flag set files": head + repo + "flagSets:\n  sources:\n    - {connection: gh, key: sets/a.yaml}\n",
		"flag files":     head + repo + "flags:\n  sources:\n    - {connection: gh, key: flags/a.toml}\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.InDelta(t, 3, cfg.Connections["gh"].MaxRequestsPerSecond(), 0)
		})
	}

	runParseErrors(t, []parseErrorCase{
		{
			name:    "a prefix cannot be listed on a github connection",
			doc:     head + repo + "flagSets:\n  sources:\n    - {connection: gh, prefix: sets/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: ghPathPrefix, wantLine: 6,
		},
		{
			name:    "no key on a github connection",
			doc:     head + repo + "flagSets:\n  sources:\n    - {connection: gh}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: pathSourceKey, wantLine: 6,
		},
		{
			name:    "a key on a connection that lists",
			doc:     head + bucket + "flagSets:\n  sources:\n    - {connection: s, key: sets/a.yaml}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: pathSourceKey, wantLine: 6,
		},
		{
			name:    "a prefix in the flags section",
			doc:     head + repo + "flags:\n  sources:\n    - {connection: gh, prefix: flags/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "flags.sources[0].prefix", wantLine: 6,
		},
	})
}
