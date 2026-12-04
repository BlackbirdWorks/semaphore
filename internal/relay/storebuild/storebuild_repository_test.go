package storebuild_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/bitbucketfake"
	"github.com/blackbirdworks/semaphore/testhelpers/gitlabfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// repositoryFake is what the fakes of a Bitbucket and a GitLab repository have in common.
type repositoryFake interface {
	http.Handler
	Put(key string, data []byte)
	RequireToken(token string)
}

// repositoryKind is one hosted repository kind: its document, its fake and its builder. The tests below run each of
// their rows for every kind.
type repositoryKind struct {
	newFake func() repositoryFake
	// build is the builder of the kind ([storebuild.Bitbucket] or [storebuild.GitLab]) over the connection of cfg.
	build func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error)
	// viaRepository builds the store over the connection of cfg through [storebuild.Repository].
	viaRepository func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error)
	// dropBundle clears the CA bundle file of the connection of cfg.
	dropBundle func(cfg *bootstrap.Config)
	// setSlug sets the repository slug of the connection of cfg.
	setSlug  func(cfg *bootstrap.Config, slug string)
	name     string
	docHead  string
	token    string // the name of the token setting in the document
	endpoint string // the path prefix of the fake
	badSlug  string // a slug that the store refuses
}

func repositoryKinds() []repositoryKind {
	return []repositoryKind{
		{
			name:     "bitbucket",
			docHead:  "version: 2\nconnections:\n  bb:\n    type: bitbucket\n    repositorySlug: acme/flags\n",
			token:    "bitbucketToken",
			endpoint: "/bb",
			badSlug:  "workspace",
			newFake: func() repositoryFake {
				return bitbucketfake.New("/bb", "acme/flags", "release", httpfake.ETag)
			},
			build: func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error) {
				return storebuild.Bitbucket(cfg.Connections["bb"].Cloud.Bitbucket, opts, tracing.Providers{}, nil)
			},
			viaRepository: func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error) {
				return storebuild.Repository(cfg.Connections["bb"].Cloud, opts, tracing.Providers{}, nil)
			},
			dropBundle: func(cfg *bootstrap.Config) { cfg.Connections["bb"].Cloud.Bitbucket.TLS.CABundleFile = "" },
			setSlug: func(cfg *bootstrap.Config, slug string) {
				cfg.Connections["bb"].Cloud.Bitbucket.RepositorySlug = slug
			},
		},
		{
			name:     "gitlab",
			docHead:  "version: 2\nconnections:\n  gl:\n    type: gitlab\n    repositorySlug: acme/team/flags\n",
			token:    "gitlabToken",
			endpoint: "/gitlab",
			badSlug:  "acme",
			newFake: func() repositoryFake {
				return gitlabfake.New("/gitlab", "acme/team/flags", "release", httpfake.ETag)
			},
			build: func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error) {
				return storebuild.GitLab(cfg.Connections["gl"].Cloud.GitLab, opts, tracing.Providers{}, nil)
			},
			viaRepository: func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error) {
				return storebuild.Repository(cfg.Connections["gl"].Cloud, opts, tracing.Providers{}, nil)
			},
			dropBundle: func(cfg *bootstrap.Config) { cfg.Connections["gl"].Cloud.GitLab.TLS.CABundleFile = "" },
			setSlug: func(cfg *bootstrap.Config, slug string) {
				cfg.Connections["gl"].Cloud.GitLab.RepositorySlug = slug
			},
		},
	}
}

// The store of a bitbucket or a gitlab connection reads the repository, the branch and the endpoint of the setting with
// the token it resolved, and the timeouts and the TLS setting are the ones of the file.
func TestRepository_Store(t *testing.T) {
	t.Parallel()

	for _, kind := range repositoryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			fake := kind.newFake()
			fake.Put("sets/a.yaml", []byte("name: a\n"))
			fake.RequireToken(canaryToken)

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			opts := options(envMap{envToken: canaryToken}, fileMap{caPath: pemText})
			doc := kind.docHead + "    branch: release\n    endpoint: " + srv.URL + kind.endpoint + "\n" +
				"    " + kind.token + ": {fromEnv: TOKEN}\n    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
				"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
			require.NoError(t, err)

			store, err := kind.build(cfg, opts)
			require.ErrorContains(t, err, "CA bundle", "the bundle of the test is no certificate")
			assert.Nil(t, store)

			kind.dropBundle(cfg)

			store, err = kind.viaRepository(cfg, opts)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "sets/a.yaml", Limit: 1 << 20})
			require.NoError(t, err)
			assert.Equal(t, "name: a\n", string(obj.Bytes))
		})
	}
}

func TestRepository_StoreFailures(t *testing.T) {
	t.Parallel()

	for _, kind := range repositoryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			doc := kind.docHead + "    " + kind.token + ": {fromEnv: TOKEN}\n    tls: {caBundleFile: /etc/ca.pem}\n"

			tests := []struct {
				opts        bootstrap.LoadOptions
				wantErr     error
				slug        string
				name        string
				wantContain string
			}{
				{
					name: "a variable that is not set", opts: options(envMap{}, fileMap{caPath: pemText}),
					wantErr: bootstrap.ErrSecretUnresolved, wantContain: kind.token,
				},
				{
					name: "a bundle that cannot be read", opts: options(envMap{envToken: canaryToken}, fileMap{}),
					wantContain: caBundleKey,
				},
				{
					name:        "a slug the store refuses",
					opts:        options(envMap{envToken: canaryToken}, fileMap{caPath: pemText}),
					slug:        kind.badSlug,
					wantContain: kind.name + " store",
				},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()

					cfg, err := bootstrap.Parse([]byte(doc), nil, options(envMap{envToken: "x"}, fileMap{caPath: pemText}))
					require.NoError(t, err)

					if tt.slug != "" {
						kind.setSlug(cfg, tt.slug)
					}

					store, err := kind.build(cfg, tt.opts)

					assertStoreRefused(t, store, err, tt.wantContain, tt.wantErr)
				})
			}
		})
	}
}
