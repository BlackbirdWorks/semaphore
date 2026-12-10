package configmapstore_test

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

const (
	filePerm = 0o600
)

// writeFile writes a file of the test and returns its path.
func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()

	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, []byte(content), filePerm))

	return path
}

// startTLS serves the fake on TLS; its certificate is the CA of the tests.
func startTLS(t *testing.T) (*kubefake.Server, *httptest.Server, string) {
	t.Helper()

	api := kubefake.New()
	srv := httptest.NewTLSServer(api)

	t.Cleanup(srv.Close)

	return api, srv, caOf(srv)
}

// caOf is the certificate of a TLS test server as a PEM bundle.
func caOf(srv *httptest.Server) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
}

func TestConfigMapStore_Get_Token(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})
	api.RequireToken(tokenOld())

	tokenFile := writeFile(t, t.TempDir(), "token", tokenOld()+"\n")
	store := storeOn(t, srv.URL, func(c *configmapstore.Config) { c.TokenFile = tokenFile })

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	seen := api.Requests()
	require.Len(t, seen, 1)
	assert.Equal(t, "Bearer "+tokenOld(), seen[0].Authorization, "the token of the file, newline trimmed")

	// the token is rotated: the file holds the new one and the server wants it
	api.RequireToken(tokenNew())
	require.NoError(t, os.WriteFile(tokenFile, []byte(tokenNew()), filePerm))

	_, err = read(t.Context(), store, keyFlags, "")
	require.NoError(t, err, "the rotated token is picked up by the next request")

	last := api.Requests()[len(api.Requests())-1]
	assert.Equal(t, "Bearer "+tokenNew(), last.Authorization)
}

func TestConfigMapStore_Get_TLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantErr    string
		minTLS     uint16
		wrongCA    bool
		noCA       bool
		wantServed bool
	}{
		{name: "the CA of the server", wantServed: true},
		{name: "the CA of the server and TLS 1.3", minTLS: tls.VersionTLS13, wantServed: true},
		{name: "the CA of another server", wrongCA: true, wantErr: "certificate signed by unknown authority"},
		{name: "the system roots", noCA: true, wantErr: "certificate"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv, bundle := startTLS(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

			store := storeOn(t, srv.URL, func(cfg *configmapstore.Config) {
				cfg.MinTLSVersion = tt.minTLS

				switch {
				case tt.wrongCA:
					cfg.CABundlePEM = tlstest.NewPair(t, 7).CertPEM
				case !tt.noCA:
					cfg.CABundlePEM = []byte(bundle)
				}
			})

			obj, err := read(t.Context(), store, keyFlags, "")

			if tt.wantServed {
				require.NoError(t, err)
				assert.Equal(t, bodyFlags, string(obj.Bytes))

				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr, "a readable cause")
			assert.NotContains(t, err.Error(), srv.URL, "no address in the error")
			assert.Empty(t, api.Requests(), "no request got through")
		})
	}
}

// serviceAccount writes the files of a pod: token and ca.crt.
func serviceAccount(t *testing.T, token, bundle string) string {
	t.Helper()

	dir := t.TempDir()

	if token != "" {
		writeFile(t, dir, "token", token)
	}

	if bundle != "" {
		writeFile(t, dir, "ca.crt", bundle)
	}

	return dir
}

// envOf is the service address of a cluster whose API server is srv.
func envOf(t *testing.T, srv *httptest.Server) func(string) (string, bool) {
	t.Helper()

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)

	env := map[string]string{"KUBERNETES_SERVICE_HOST": host, "KUBERNETES_SERVICE_PORT": port}

	return func(name string) (string, bool) {
		value, ok := env[name]

		return value, ok
	}
}

func TestNewConfigMapStore_InCluster(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		token     string
		wantToken string
		noCA      bool
		noEnv     bool
	}{
		{name: "a pod", token: tokenOld() + "\n", wantToken: "Bearer " + tokenOld()},
		{name: "no token file", wantErr: configmapstore.ErrServiceAccount},
		{name: "an empty token file", token: " \n", wantErr: configmapstore.ErrServiceAccount},
		{name: "no CA file", token: tokenOld(), noCA: true, wantErr: configmapstore.ErrServiceAccount},
		{name: "no service address", token: tokenOld(), noEnv: true, wantErr: configmapstore.ErrNotInCluster},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv, bundle := startTLS(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

			cfg := &configmapstore.Config{Namespace: nsName, ConfigMap: cmName, LookupEnv: envOf(t, srv)}
			if tt.noEnv {
				cfg.LookupEnv = func(string) (string, bool) { return "", false }
			}

			if tt.noCA {
				bundle = ""
			}

			cfg.ServiceAccountDir = serviceAccount(t, tt.token, bundle)

			store, err := configmapstore.New(cfg)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)

				return
			}

			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

			_, err = read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			assert.Equal(t, tt.wantToken, api.Requests()[0].Authorization)
		})
	}
}

// TestNew_InClusterWrongCA: the CA file of the pod is the one that is trusted, not the system roots.
func TestNewConfigMapStore_InClusterWrongCA(t *testing.T) {
	t.Parallel()

	api, srv, _ := startTLS(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

	store, err := configmapstore.New(&configmapstore.Config{
		Namespace: nsName, ConfigMap: cmName, LookupEnv: envOf(t, srv),
		ServiceAccountDir: serviceAccount(t, tokenOld(), string(tlstest.NewPair(t, 8).CertPEM)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	_, err = read(t.Context(), store, keyFlags, "")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "certificate signed by unknown authority")
	assert.Empty(t, api.Requests())
}

// TestStore_Get_Redirect: a redirect to another host is refused and the other host sees nothing, the token included.
func TestConfigMapStore_Get_Redirect(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	t.Cleanup(other.Close)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/elsewhere", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)

	store := storeOn(t, srv.URL, func(c *configmapstore.Config) {
		c.TokenFile = writeFile(t, t.TempDir(), "token", tokenOld())
	})

	_, err := read(t.Context(), store, keyFlags, "")

	require.Error(t, err)
	assert.Zero(t, hits.Load(), "the other host saw a request")
}

// TestStore_Get_TokenFileGone: a token file that disappears fails the request, and the error holds neither the path
// nor an address.
func TestConfigMapStore_Get_TokenFileGone(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

	dir := t.TempDir()
	tokenFile := writeFile(t, dir, "token", tokenOld())
	store := storeOn(t, srv.URL, func(c *configmapstore.Config) { c.TokenFile = tokenFile })

	require.NoError(t, os.Remove(tokenFile))

	_, err := read(t.Context(), store, keyFlags, "")

	require.ErrorIs(t, err, configmapstore.ErrTokenFile)
	assert.NotContains(t, err.Error(), dir)
	assert.Empty(t, api.Requests(), "nothing was sent without a token")

	require.NoError(t, os.WriteFile(tokenFile, []byte(" \n"), filePerm))

	_, err = read(t.Context(), store, keyFlags, "")
	require.ErrorIs(t, err, configmapstore.ErrTokenFile, "an empty file is no token")
}

// tokenOld returns the fake value that the tests use.
func tokenOld() string {
	return testsecret.Decode("dG9rZW4tb2YtdGhlLWZpcnN0LWhvdXI=")
}

// tokenNew returns the fake value that the tests use.
func tokenNew() string {
	return testsecret.Decode("dG9rZW4tb2YtdGhlLW5leHQtaG91cg==")
}
