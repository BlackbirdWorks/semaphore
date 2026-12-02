package storebuild_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/bitbucketfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const bbDocHead = "version: 2\nconnections:\n  bb:\n    type: bitbucket\n    repositorySlug: acme/flags\n"

// The store of a bitbucket connection reads the repository, the branch and the endpoint of the setting with the token
// it resolved, and the timeouts and the TLS setting are the ones of the file.
func TestBitbucket_Store(t *testing.T) {
	t.Parallel()

	fake := bitbucketfake.New("/bb", "acme/flags", "release", httpfake.ETag)
	fake.Put("sets/bb.yaml", []byte("name: a\n"))
	fake.RequireToken(canaryToken)

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	opts := options(envMap{envToken: canaryToken}, fileMap{caPath: pemText})
	doc := bbDocHead + "    branch: release\n    endpoint: " + srv.URL + "/bb\n" +
		"    bitbucketToken: {fromEnv: TOKEN}\n    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
		"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.Bitbucket(cfg.Connections["bb"].Cloud.Bitbucket, opts, tracing.Providers{}, nil)
	require.ErrorContains(t, err, "CA bundle", "the bundle of the test is no certificate")
	assert.Nil(t, store)

	cfg.Connections["bb"].Cloud.Bitbucket.TLS.CABundleFile = ""

	store, err = storebuild.Repository(cfg.Connections["bb"].Cloud, opts, tracing.Providers{}, nil)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "sets/bb.yaml", Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
}

func TestBitbucket_StoreFailures(t *testing.T) {
	t.Parallel()

	const doc = bbDocHead + "    bitbucketToken: {fromEnv: TOKEN}\n    tls: {caBundleFile: /etc/ca.pem}\n"

	tests := []struct {
		opts        bootstrap.LoadOptions
		mod         func(*bootstrap.BitbucketConnection)
		wantErr     error
		name        string
		wantContain string
	}{
		{
			name: "bitbucket: a variable that is not set", opts: options(envMap{}, fileMap{caPath: pemText}),
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: "bitbucketToken",
		},
		{
			name: "bitbucket: a bundle that cannot be read", opts: options(envMap{envToken: canaryToken}, fileMap{}),
			wantContain: caBundleKey,
		},
		{
			name:        "bitbucket: a slug the store refuses",
			opts:        options(envMap{envToken: canaryToken}, fileMap{caPath: pemText}),
			mod:         func(c *bootstrap.BitbucketConnection) { c.RepositorySlug = "workspace" },
			wantContain: "bitbucket store",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(envMap{envToken: "x"}, fileMap{caPath: pemText}))
			require.NoError(t, err)

			conn := cfg.Connections["bb"].Cloud.Bitbucket
			if tt.mod != nil {
				tt.mod(conn)
			}

			store, err := storebuild.Bitbucket(conn, tt.opts, tracing.Providers{}, nil)

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)
			assert.NotContains(t, err.Error(), "CANARY")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}
