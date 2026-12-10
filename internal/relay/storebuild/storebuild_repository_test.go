package storebuild_test

import (
	"fmt"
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
	// handles are the settings of the connection of cfg that the tests change.
	handles func(cfg *bootstrap.Config) repositoryHandles
	name    string
	// id is the name of the connection in the document.
	id       string
	docHead  string
	token    string // the name of the token setting in the document
	endpoint string // the path prefix of the fake
	badSlug  string // a slug that the store refuses
}

// repositoryHandles point into the connection of a kind.
type repositoryHandles struct {
	tls  *bootstrap.HTTPTLS
	slug *string
}

// viaRepository builds the store over the connection of cfg through [storebuild.Repository].
func (k *repositoryKind) viaRepository(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error) {
	store, err := storebuild.Repository(cfg.Connections[k.id].Cloud, opts, tracing.Providers{}, nil)
	if err != nil {
		return nil, fmt.Errorf("repository store: %w", err)
	}

	return store, nil
}

func newRepositoryKind(name, id, slug, token, endpoint, badSlug string, newFake func() repositoryFake) repositoryKind {
	return repositoryKind{
		name:     name,
		id:       id,
		docHead:  "version: 2\nconnections:\n  " + id + ":\n    type: " + name + "\n    repositorySlug: " + slug + "\n",
		token:    token,
		endpoint: endpoint,
		badSlug:  badSlug,
		newFake:  newFake,
	}
}

func repositoryKinds() []repositoryKind {
	bitbucket := newRepositoryKind("bitbucket", "bb", "acme/flags", "bitbucketToken", "/bb", "workspace",
		func() repositoryFake { return bitbucketfake.New("/bb", "acme/flags", "release", httpfake.ETag) })
	bitbucket.build = func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error) {
		return storebuild.Bitbucket(cfg.Connections["bb"].Cloud.Bitbucket, opts, tracing.Providers{}, nil)
	}
	bitbucket.handles = func(cfg *bootstrap.Config) repositoryHandles {
		conn := cfg.Connections["bb"].Cloud.Bitbucket

		return repositoryHandles{tls: conn.TLS, slug: &conn.RepositorySlug}
	}

	gitlab := newRepositoryKind("gitlab", "gl", "acme/team/flags", "gitlabToken", "/gitlab", "acme",
		func() repositoryFake { return gitlabfake.New("/gitlab", "acme/team/flags", "release", httpfake.ETag) })
	gitlab.build = func(cfg *bootstrap.Config, opts bootstrap.LoadOptions) (*httpstore.Store, error) {
		return storebuild.GitLab(cfg.Connections["gl"].Cloud.GitLab, opts, tracing.Providers{}, nil)
	}
	gitlab.handles = func(cfg *bootstrap.Config) repositoryHandles {
		conn := cfg.Connections["gl"].Cloud.GitLab

		return repositoryHandles{tls: conn.TLS, slug: &conn.RepositorySlug}
	}

	return []repositoryKind{bitbucket, gitlab}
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
			fake.RequireToken(canaryToken())

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			opts := options(envMap{envToken(): canaryToken()}, fileMap{caPath: pemText})
			doc := kind.docHead + "    branch: release\n    endpoint: " + srv.URL + kind.endpoint + "\n" +
				"    " + kind.token + ": {fromEnv: TOKEN}\n    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
				"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
			require.NoError(t, err)

			store, err := kind.build(cfg, opts)
			require.ErrorContains(t, err, "CA bundle", "the bundle of the test is no certificate")
			assert.Nil(t, store)

			kind.handles(cfg).tls.CABundleFile = ""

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
					name: rowSecretUnset, opts: options(envMap{}, fileMap{caPath: pemText}),
					wantErr: bootstrap.ErrSecretUnresolved, wantContain: kind.token,
				},
				{
					name: rowBundleUnreadable, opts: options(envMap{envToken(): canaryToken()}, fileMap{}),
					wantContain: caBundleKey,
				},
				{
					name:        "a slug the store refuses",
					opts:        options(envMap{envToken(): canaryToken()}, fileMap{caPath: pemText}),
					slug:        kind.badSlug,
					wantContain: kind.name + " store",
				},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()

					cfg, err := bootstrap.Parse(
						[]byte(doc),
						nil,
						options(envMap{envToken(): "x"}, fileMap{caPath: pemText}),
					)
					require.NoError(t, err)

					if tt.slug != "" {
						*kind.handles(cfg).slug = tt.slug
					}

					store, err := kind.build(cfg, tt.opts)

					assertStoreRefused(t, store, err, tt.wantContain, tt.wantErr)
				})
			}
		})
	}
}
