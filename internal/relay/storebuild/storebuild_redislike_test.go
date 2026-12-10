package storebuild_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// redisLike is one of the two kinds that speak the redis protocol: what differs between them is how the document of
// the connection reads, which builder makes its store, and which dialer of the segment store dials it.
type redisLike struct {
	doc         func(address, extra string) string
	connection  func(cfg *bootstrap.Config) bootstrap.Connection
	build       func(conn *bootstrap.Connection, opts bootstrap.LoadOptions) (objectstore.ObjectStore, error)
	segmentDial func(
		ctx context.Context, conn *bootstrap.Connection, opts bootstrap.LoadOptions,
	) (segmentstore.Handle, error)
	name string
	// oneConnectionExtra is the part of the connection that the one-connection row adds.
	oneConnectionExtra string
}

func redisLikeKinds() []redisLike {
	return []redisLike{
		{
			name:               "redis",
			oneConnectionExtra: "    keyPrefix: \"acme:\"\n    atomic: true\n",
			doc:                redisDoc,
			connection:         func(cfg *bootstrap.Config) bootstrap.Connection { return cfg.Connections["r"] },
			build: func(conn *bootstrap.Connection, opts bootstrap.LoadOptions) (objectstore.ObjectStore, error) {
				store, err := storebuild.Redis(conn.Redis, opts, tracing.Providers{})
				if err != nil {
					return nil, fmt.Errorf("build the store of the kind: %w", err)
				}

				return store, nil
			},
			segmentDial: func(ctx context.Context, conn *bootstrap.Connection, opts bootstrap.LoadOptions) (
				segmentstore.Handle, error,
			) {
				return redisdial.New().Plan(conn, &segmentstore.Env{Secrets: opts}).Dial(ctx)
			},
		},
		{
			name:               "valkey",
			oneConnectionExtra: "    keyPrefix: \"acme:\"\n",
			doc:                valkeyDoc,
			connection:         func(cfg *bootstrap.Config) bootstrap.Connection { return cfg.Connections["v"] },
			build: func(conn *bootstrap.Connection, opts bootstrap.LoadOptions) (objectstore.ObjectStore, error) {
				store, err := storebuild.Valkey(conn.Valkey, opts, tracing.Providers{})
				if err != nil {
					return nil, fmt.Errorf("build the store of the kind: %w", err)
				}

				return store, nil
			},
			segmentDial: func(ctx context.Context, conn *bootstrap.Connection, opts bootstrap.LoadOptions) (
				segmentstore.Handle, error,
			) {
				return valkeydial.New().Plan(conn, &segmentstore.Env{Secrets: opts}).Dial(ctx)
			},
		},
	}
}

// The store of a redis or a valkey connection reads with the login of the connection, over TLS with the CA bundle of
// the file, and presents its flag files.
func TestRedisLike_Store(t *testing.T) {
	t.Parallel()

	for _, kind := range redisLikeKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			stub, caPEM := dialtest.StartTLSStub(t, nil, nil)
			stub.RequireAuth(redisUser, redisPassword())
			stub.Put(redisSetKey, "name: a\n")
			stub.Put("goff:alpha", `{"variations":{"v":1}}`)

			opts := options(envMap{redisEnv: redisPassword()}, fileMap{caPath: string(caPEM)})

			cfg, err := bootstrap.Parse([]byte(kind.doc(stub.Address(),
				"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n    maxRequestsPerSecond: 5\n"+
					"    flagFiles: [{key: goff.json, prefix: \"goff:\"}]\n")), nil, opts)
			require.NoError(t, err)

			conn := kind.connection(cfg)

			store, err := kind.build(&conn, opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
			require.NoError(t, err)
			assert.Equal(t, "name: a\n", string(obj.Bytes))

			obj, err = store.Get(t.Context(), objectstore.GetRequest{Key: goffFile, Limit: 1 << 20})
			require.NoError(t, err)
			assert.JSONEq(t, `{"alpha":{"variations":{"v":1}}}`, string(obj.Bytes))
		})
	}
}

// One connection serves the segments and the flags: the segment store dials it, and the flag store reads through it,
// with the same login and the same server.
func TestRedisLike_OneConnectionForSegmentsAndFlags(t *testing.T) {
	t.Parallel()

	for _, kind := range redisLikeKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.RequireAuth(redisUser, redisPassword())
			stub.Put(redisSetKey, "name: a\n")

			opts := options(envMap{redisEnv: redisPassword()}, nil)

			cfg, err := bootstrap.Parse([]byte(kind.doc(stub.Address(), kind.oneConnectionExtra)), nil, opts)
			require.NoError(t, err)

			conn := kind.connection(cfg)

			handle, err := kind.segmentDial(t.Context(), &conn, opts)
			require.NoError(t, err)
			require.NoError(t, handle.Close())

			store, err := kind.build(&conn, opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
			require.NoError(t, err)
			assert.Equal(t, "name: a\n", string(obj.Bytes))
		})
	}
}
