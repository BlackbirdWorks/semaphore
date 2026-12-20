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
	cmDocHead      = "version: 2\nconnections:\n  cm:\n    type: kubernetesConfigMap\n"
	cmNames        = "    namespace: flags\n    configMap: flag-sets\n"
	cmPathNS       = "connections.cm.namespace"
	cmPathName     = "connections.cm.configMap"
	cmPathTok      = "connections.cm.tokenFile"
	cmPathEndpoint = "connections.cm.endpoint"
	cmPathCA       = "connections.cm.tls.caBundleFile"
)

func TestKubernetesConfigMapConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest connection: a pod", doc: cmDocHead + cmNames},
		{
			name: "every setting for an endpoint",
			doc: cmDocHead + cmNames + "    endpoint: https://kube.example.com:6443/prefix\n" +
				"    tokenFile: /run/token\n    maxRequestsPerSecond: 2\n" +
				"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n    timeouts: {request: 9s}\n",
		},
		{
			name: "kubernetesConfigMap: a loopback endpoint in cleartext",
			doc:  cmDocHead + cmNames + "    endpoint: http://127.0.0.1:8001\n",
		},
		{
			name: "a kubeconfig file with a context and the watch off",
			doc:  cmDocHead + cmNames + "    kubeconfig: /etc/kube/config\n    context: prod\n    watch: false\n",
		},
		{
			name: "a kubeconfig file with the TLS floor of the defaults",
			doc:  cmDocHead + cmNames + "    kubeconfig: /etc/kube/config\n    tls: {minVersion: \"1.2\"}\n",
		},
		{
			name:     "a context without a kubeconfig file",
			doc:      cmDocHead + cmNames + "    context: prod\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: "connections.cm.context",
		},
		{
			name:     "a kubeconfig file with an endpoint",
			doc:      cmDocHead + cmNames + "    kubeconfig: /k\n    endpoint: https://kube.example.com\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: cmPathEndpoint,
		},
		{
			name:     "a kubeconfig file with a token file",
			doc:      cmDocHead + cmNames + "    kubeconfig: /k\n    tokenFile: /t\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: cmPathTok,
		},
		{
			name:     "a kubeconfig file with a CA bundle",
			doc:      cmDocHead + cmNames + "    kubeconfig: /k\n    tls: {caBundleFile: /ca.pem}\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: cmPathCA,
		},
		{
			name:     "a kubeconfig file with TLS 1.3",
			doc:      cmDocHead + cmNames + "    kubeconfig: /k\n    tls: {minVersion: \"1.3\"}\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: "connections.cm.tls.minVersion",
		},
		{name: "a minimum TLS version for a pod", doc: cmDocHead + cmNames + "    tls: {minVersion: \"1.3\"}\n"},
		{
			name:     "no namespace",
			doc:      cmDocHead + "    configMap: a\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: cmPathNS,
		},
		{
			name: "no ConfigMap", doc: cmDocHead + "    namespace: a\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: cmPathName,
		},
		{
			name: "a namespace with a dot", doc: cmDocHead + "    namespace: a.b\n    configMap: a\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: cmPathNS,
		},
		{
			name: "a ConfigMap in upper case", doc: cmDocHead + "    namespace: a\n    configMap: Flags\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: cmPathName,
		},
		{
			name: "a ConfigMap that is a path", doc: cmDocHead + "    namespace: a\n    configMap: a/b\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: cmPathName,
		},
		{
			name:    "kubernetesConfigMap: an endpoint in cleartext",
			doc:     cmDocHead + cmNames + "    endpoint: http://kube.example.com\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: cmPathEndpoint,
		},
		{
			name: "kubernetesConfigMap: an endpoint with a token in its user-info",
			doc: cmDocHead + cmNames + "    endpoint: https://u:" + testsecret.Decode(
				"Q0FOQVJZ",
			) + "@kube.example.com\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: cmPathEndpoint,
		},
		{
			name:    "a token file without an endpoint",
			doc:     cmDocHead + cmNames + "    tokenFile: /run/token\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: cmPathTok,
		},
		{
			name:    "a CA bundle without an endpoint",
			doc:     cmDocHead + cmNames + "    tls: {caBundleFile: /etc/ca.pem}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: cmPathCA,
		},
		{
			name:     "kubernetesConfigMap: a TLS version that does not exist",
			doc:      cmDocHead + cmNames + "    tls: {minVersion: \"1.1\"}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.cm.tls.minVersion",
		},
		{
			name:     "a request timeout above the bound",
			doc:      cmDocHead + cmNames + "    timeouts: {request: 11m}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.cm.timeouts.request",
		},
		{
			name:     "kubernetesConfigMap: the key of another kind",
			doc:      cmDocHead + cmNames + "    githubToken: {fromEnv: T}\n",
			wantErr:  bootstrap.ErrUnknownKey,
			wantPath: "connections.cm.githubToken",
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
				assert.Equal(t, bootstrap.TypeKubernetesConfigMap, cfg.Connections["cm"].Type())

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

func TestKubernetesConfigMapConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(cmDocHead+cmNames), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["cm"].Cloud.KubernetesConfigMap()
	require.NotNil(t, conn)

	assert.Empty(t, conn.Endpoint, "a pod uses its service account")
	assert.Empty(t, conn.TokenFile)
	assert.Equal(t, bootstrap.TLSVersion12, conn.TLS.MinVersion)
	assert.Equal(t, 30*time.Second, time.Duration(*conn.Timeouts.Request))
	assert.Empty(t, conn.Kubeconfig, "no kubeconfig file is read unless one is named")
	assert.Empty(t, conn.Context)
	assert.True(t, conn.WatchEnabled(), "the watch is on by default")
	assert.True(t, cfg.Connections["cm"].KeyOnly())
	assert.Zero(t, cfg.Connections["cm"].MaxRequestsPerSecond())
}

func TestKubernetesConfigMapConnection_WatchEnabled(t *testing.T) {
	t.Parallel()

	off, enabled := false, true

	tests := []struct {
		conn *bootstrap.KubernetesConfigMapConnection
		name string
		want bool
	}{
		{name: "not set", conn: &bootstrap.KubernetesConfigMapConnection{}, want: true},
		{name: "true", conn: &bootstrap.KubernetesConfigMapConnection{Watch: &enabled}, want: true},
		{name: "false", conn: &bootstrap.KubernetesConfigMapConnection{Watch: &off}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.conn.WatchEnabled())
		})
	}
}

// The connection prints no more than its type, and holds no secret: the token is a file path.
func TestKubernetesConfigMapConnection_Dumps(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse(
		[]byte(cmDocHead+cmNames+"    endpoint: https://kube.example.com\n    tokenFile: /run/token\n"), nil,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
	)
	require.NoError(t, err)

	asJSON, err := jsonv2.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	assert.Contains(t, string(asJSON), `"tokenFile":"`+"/run/token"+`"`)
	assert.Contains(t, string(asYAML), "configMap: flag-sets")
	assert.Equal(t, "Connection{kubernetesConfigMap}", fmt.Sprintf("%v", cfg.Connections["cm"]))
}

// A kubernetesConfigMap connection names its flag set files and flag files by key, and takes the request limit.
func TestFlagSources_KubernetesConfigMapConnections(t *testing.T) {
	t.Parallel()

	const (
		conn = "  cm: {type: kubernetesConfigMap, namespace: flags, configMap: sets, maxRequestsPerSecond: 3}\n"
		head = "version: 2\nconnections:\n"
	)

	runRequestLimitDocs(t, map[string]string{
		"kubernetesConfigMap flag set files": head + conn +
			"flagSets:\n  sources:\n    - {connection: cm, key: team-a.yaml}\n",
		"kubernetesConfigMap flag files": head + conn +
			"flags:\n  sources:\n    - {connection: cm, key: flags-a.toml}\n",
	}, "cm", 3)

	runParseErrors(t, []parseErrorCase{
		{
			name:    "a prefix cannot be listed on a kubernetesConfigMap connection",
			doc:     head + conn + "flagSets:\n  sources:\n    - {connection: cm, prefix: sets/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: ghPathPrefix, wantLine: 6,
		},
		{
			name:    "kubernetesConfigMap: a prefix in the flags section",
			doc:     head + conn + "flags:\n  sources:\n    - {connection: cm, prefix: flags/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: bbPathFlagsPrefix, wantLine: 6,
		},
	})
}

// The refusal of a cleartext endpoint names the rule and the setting that lifts it, for the kind that has one: an http
// connection has allowCleartext, a kubernetesConfigMap connection has not.
func TestConnections_CleartextEndpointText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		doc          string
		wantContains string
		wantAbsent   string
	}{
		{
			name:         "kubernetesConfigMap: no setting is offered",
			doc:          cmDocHead + cmNames + "    endpoint: http://10.1.2.3:8080\n",
			wantContains: "cleartext http is allowed for a loopback host only: use https",
			wantAbsent:   "allowCleartext",
		},
		{
			name:         "http: allowCleartext is offered",
			doc:          "version: 2\nconnections:\n  web:\n    type: http\n    url: \"http://files.example.com/c\"\n",
			wantContains: "use https or set allowCleartext",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

			require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
			assert.Contains(t, err.Error(), tt.wantContains)

			if tt.wantAbsent != "" {
				assert.NotContains(t, err.Error(), tt.wantAbsent)
			}
		})
	}
}
