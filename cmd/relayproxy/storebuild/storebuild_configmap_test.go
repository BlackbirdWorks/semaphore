package storebuild_test

import (
	"context"
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
)

const cmDocHead = "version: 2\nconnections:\n  cm:\n    type: kubernetesConfigMap\n    namespace: flags\n" +
	"    configMap: flag-sets\n"

// The store of a kubernetesConfigMap connection reads the ConfigMap of the setting at its endpoint, with the token of
// the token file and the CA bundle of the file.
func TestConfigMap_Store(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	api.Create("flags", "flag-sets", map[string]string{"sets.yaml": "name: a\n"})
	api.RequireToken(canaryToken)

	srv := httptest.NewTLSServer(api)
	t.Cleanup(srv.Close)

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte(canaryToken), 0o600))

	bundle := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
	opts := options(nil, fileMap{caPath: bundle})
	doc := cmDocHead + "    endpoint: " + srv.URL + "\n    tokenFile: " + tokenFile + "\n" +
		"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n    timeouts: {request: 9s}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.ConfigMap(cfg.Connections["cm"].Cloud.ConfigMap, opts, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "sets.yaml", Limit: 1 << 20})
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

			store, err := storebuild.ConfigMap(cfg.Connections["cm"].Cloud.ConfigMap, tt.opts, tracing.Providers{})

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}
