package storebuild_test

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const ghDocHead = "version: 2\nconnections:\n  gh:\n    type: github\n    repositorySlug: acme/flags\n"

// The store of a github connection reads the repository, the branch and the endpoint of the setting, with the token it
// resolved, and the timeouts and the TLS setting are the ones of the file.
func TestGitHub_Store(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", "acme/flags", "release")
	fake.Put("sets/a.yaml", []byte("name: a\n"))
	fake.RequireToken(canaryToken())

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	opts := options(envMap{envToken: canaryToken()}, fileMap{caPath: pemText})
	doc := ghDocHead + "    branch: release\n    endpoint: " + srv.URL + "/api/v3\n" +
		"    githubToken: {fromEnv: TOKEN}\n    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
		"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.GitHub(cfg.Connections["gh"].Cloud.GitHub, opts, tracing.Providers{}, nil)
	require.ErrorContains(t, err, "CA bundle", "the bundle of the test is no certificate")
	assert.Nil(t, store)

	cfg.Connections["gh"].Cloud.GitHub.TLS.CABundleFile = ""

	store, err = storebuild.Repository(cfg.Connections["gh"].Cloud, opts, tracing.Providers{}, nil)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "sets/a.yaml", Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
}

func TestGitHub_StoreFailures(t *testing.T) {
	t.Parallel()

	const doc = ghDocHead + "    githubToken: {fromEnv: TOKEN}\n    tls: {caBundleFile: /etc/ca.pem}\n"

	tests := []struct {
		opts        bootstrap.LoadOptions
		mod         func(*bootstrap.GitHubConnection)
		wantErr     error
		name        string
		wantContain string
	}{
		{
			name: rowSecretUnset, opts: options(envMap{}, fileMap{caPath: pemText}),
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: "githubToken",
		},
		{
			name: "a token that is empty", opts: options(envMap{envToken: " "}, fileMap{caPath: pemText}),
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: "githubToken",
		},
		{
			name: rowBundleUnreadable, opts: options(envMap{envToken: canaryToken()}, fileMap{}),
			wantContain: caBundleKey,
		},
		{
			name: "an empty bundle", opts: options(envMap{envToken: canaryToken()}, fileMap{caPath: ""}),
			wantErr: objectstore.ErrInvalidConfig, wantContain: caBundleKey,
		},
		{
			name: "no file reader",
			opts: bootstrap.LoadOptions{
				LookupEnv:          envMap{envToken: canaryToken()}.lookup,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
			wantErr:     bootstrap.ErrNoReader,
			wantContain: caBundleKey,
		},
		{
			name: "a slug the store refuses", opts: options(envMap{envToken: canaryToken()}, fileMap{caPath: pemText}),
			mod:         func(c *bootstrap.GitHubConnection) { c.RepositorySlug = "acme" },
			wantContain: "github store",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(envMap{envToken: "x"}, fileMap{caPath: pemText}))
			require.NoError(t, err)

			conn := cfg.Connections["gh"].Cloud.GitHub
			if tt.mod != nil {
				tt.mod(conn)
			}

			store, err := storebuild.GitHub(conn, tt.opts, tracing.Providers{}, nil)

			assertStoreRefused(t, store, err, tt.wantContain, tt.wantErr)
		})
	}
}

// A github connection with App settings reads the key from its reference, exchanges the JWT at the endpoint and reads
// with the installation token.
func TestGitHub_StoreApp(t *testing.T) {
	t.Parallel()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	keyPEM := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))

	installToken := testsecret.Decode("Z2hzX0FQUC1UT0tFTg==")

	fake := githubfake.New("", "acme/flags", "main")
	fake.Put(redisSetKey, []byte("name: a\n"))
	fake.Installation(2, func(string) (int, string) {
		fake.RequireToken(installToken)

		return http.StatusCreated, `{"token":"` + installToken + `","expires_at":"2099-01-01T00:00:00Z"}`
	})

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	opts := options(envMap{"KEY": keyPEM}, fileMap{})
	doc := ghDocHead + "    endpoint: " + srv.URL +
		"\n    appId: 1\n    installationId: 2\n    appPrivateKey: {fromEnv: KEY}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.GitHub(cfg.Connections["gh"].Cloud.GitHub, opts, tracing.Providers{}, nil)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))

	// the key reference that does not resolve, and a key that is not a key, name the setting and never the value
	for name, env := range map[string]envMap{"unset": {}, "not a key": {"KEY": "CANARY-NOT-A-KEY"}} {
		conn := cfg.Connections["gh"].Cloud.GitHub

		_, err = storebuild.GitHub(conn, options(env, fileMap{}), tracing.Providers{}, nil)
		require.Error(t, err, name)
		assert.NotContains(t, err.Error(), "CANARY", name)
	}
}

// WithRoundTripper sends the requests of the store through the transport that it is given, and a nil transport leaves
// the store with its own.
func TestWithRoundTripper(t *testing.T) {
	t.Parallel()

	opts := options(envMap{envToken: canaryToken()}, nil)
	doc := ghDocHead + "    endpoint: https://api.test/api/v3\n    githubToken: {fromEnv: TOKEN}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	fake := githubfake.New("/api/v3", "acme/flags", "main")
	fake.Put(redisSetKey, []byte("name: a\n"))
	fake.RequireToken(canaryToken())

	network := memhttp.New()
	network.Handle("api.test", fake)

	store, err := storebuild.GitHub(
		cfg.Connections["gh"].Cloud.GitHub, opts, tracing.Providers{}, nil, storebuild.WithRoundTripper(network),
	)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
	assert.NotEmpty(t, network.Requests())

	plain, err := storebuild.GitHub(
		cfg.Connections["gh"].Cloud.GitHub, opts, tracing.Providers{}, nil, storebuild.WithRoundTripper(nil),
	)
	require.NoError(t, err)
	t.Cleanup(plain.CloseIdleConnections)

	_, err = plain.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.Error(t, err, "its own transport has no host api.test")
	assert.Len(t, network.Requests(), 1, "the nil transport did not reach the network")
}
