package storebuild_test

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
)

// setsKey is the data key that the rows read.
const setsKey = "sets.yaml"

const cmDocHead = "version: 2\nconnections:\n  cm:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
	"    configMap: flag-sets\n"

// The store of a kubernetesConfigMap connection reads the ConfigMap of the setting at its endpoint, with the token of
// the token file and the CA bundle of the file.
func TestConfigMap_Store(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	api.Create("flags", "flag-sets", map[string]string{setsKey: "name: a\n"})
	api.RequireToken(canaryToken())

	srv := httptest.NewTLSServer(api)
	t.Cleanup(srv.Close)

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte(canaryToken()), 0o600))

	bundle := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
	opts := options(nil, fileMap{caPath: bundle})
	doc := cmDocHead + "    endpoint: " + srv.URL + "\n    tokenFile: " + tokenFile + "\n" +
		"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n    timeouts: {request: 9s}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.ConfigMap(cfg.Connections["cm"].Cloud.ConfigMap, opts, tracing.Providers{}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: setsKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
}

func TestConfigMap_StoreFailures(t *testing.T) {
	t.Parallel()

	const doc = cmDocHead + "    endpoint: https://kube.example.com\n    tls: {caBundleFile: /etc/ca.pem}\n"

	tests := []struct {
		opts        bootstrap.LoadOptions
		wantErr     error
		name        string
		wantContain string
	}{
		{name: "the bundle of the ConfigMap cannot be read", opts: options(nil, fileMap{}), wantContain: caBundleKey},
		{
			name: "a bundle that holds no certificate", opts: options(nil, fileMap{caPath: pemText}),
			wantErr: configmapstore.ErrTLS, wantContain: "kubernetesConfigMap store",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, fileMap{caPath: pemText}))
			require.NoError(t, err)

			store, err := storebuild.ConfigMap(cfg.Connections["cm"].Cloud.ConfigMap, tt.opts, tracing.Providers{}, nil)

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

// The store of a connection with a kubeconfig file reads the cluster and the user of that file's context.
func TestConfigMap_StoreKubeconfig(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	api.Create("flags", "flag-sets", map[string]string{setsKey: "name: kube\n"})
	api.RequireToken(canaryToken())

	srv := httptest.NewTLSServer(api)
	t.Cleanup(srv.Close)

	authority := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: srv.Certificate().Raw,
	}))
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	text := "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster: {server: " + srv.URL +
		", certificate-authority-data: " + authority + "}\nusers:\n- name: u\n  user: {token: " + canaryToken() + "}\n" +
		"contexts:\n- name: chosen\n  context: {cluster: c, user: u}\n"
	require.NoError(t, os.WriteFile(kubeconfig, []byte(text), 0o600))

	cfg, err := bootstrap.Parse([]byte(cmDocHead+"    kubeconfig: "+kubeconfig+"\n    context: chosen\n"), nil,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		})
	require.NoError(t, err)

	store, err := storebuild.ConfigMap(
		cfg.Connections["cm"].Cloud.ConfigMap,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
		tracing.Providers{},
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: setsKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: kube\n", string(obj.Bytes))
}
