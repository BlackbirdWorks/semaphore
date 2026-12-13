package storebuild_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	mongoURIEnv = "MONGO_URI"
	bareURI     = "mongodb://h"
	setsJSONKey = "sets.json"
)

func mongoDoc(extra string) string {
	return "version: 2\nconnections:\n  db:\n    type: mongodb\n    database: flags\n    uri: {fromEnv: " + mongoURIEnv +
		"}\n" + extra
}

// The store of a mongodb connection reads the collection of the setting, with the URI of the environment.
func TestMongoDB_Store(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set("flags", "sets", bson.D{{Key: "_id", Value: 1}, {Key: "flag", Value: "a"}})

	opts := options(envMap{mongoURIEnv: srv.URI()}, nil)

	cfg, err := bootstrap.Parse(
		[]byte(mongoDoc("    timeouts: {request: 9s}\n    tls: {minVersion: \"1.3\"}\n"+
			"    client: {maxPoolSize: 8, minPoolSize: 1, connectTimeout: 4s}\n")),
		nil,
		opts,
	)
	require.NoError(t, err)

	store, err := storebuild.MongoDB(t.Context(), cfg.Connections["db"].Cloud.Mongo, opts, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: setsJSONKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(obj.Bytes))
}

func TestMongoDB_WithMongoDialer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := mongofake.NewInMemory(t)
		srv.Set("flags", "sets", bson.D{{Key: "_id", Value: 1}, {Key: "flag", Value: "a"}})

		opts := options(envMap{mongoURIEnv: srv.URI()}, nil)
		cfg, err := bootstrap.Parse([]byte(mongoDoc("")), nil, opts)
		require.NoError(t, err)

		var dials atomic.Int32

		store, err := storebuild.MongoDB(
			t.Context(), cfg.Connections["db"].Cloud.Mongo, opts, tracing.Providers{},
			storebuild.WithMongoDialer(func(ctx context.Context, network, address string) (net.Conn, error) {
				dials.Add(1)

				return srv.DialContext(ctx, network, address)
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

		obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: setsJSONKey, Limit: 1 << 20})
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{}}`, string(obj.Bytes))
		assert.Positive(t, dials.Load())
	})
}

func TestMongoDB_StoreFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		env         envMap
		files       fileMap
		extra       string
		name        string
		wantContain string
	}{
		{name: "the URI is not in the environment", env: envMap{}, wantContain: "uri"},
		{name: "the URI is empty", env: envMap{mongoURIEnv: "  "}, wantContain: "uri"},
		{
			name:        "a URI the driver cannot parse",
			env:         envMap{mongoURIEnv: "http://u:" + testsecret.Decode("Q0FOQVJZ") + "@h"},
			wantErr:     mongostore.ErrURI,
			wantContain: "mongodb store",
		},
		{
			name:        "the bundle cannot be read",
			env:         envMap{mongoURIEnv: bareURI},
			extra:       "    tls: {caBundleFile: /etc/ca.pem}\n",
			files:       fileMap{},
			wantContain: caBundleKey,
		},
		{
			name: "a bundle that holds no certificate", env: envMap{mongoURIEnv: bareURI},
			extra: "    tls: {caBundleFile: /etc/ca.pem}\n", files: fileMap{caPath: pemText},
			wantErr: mongostore.ErrTLS, wantContain: "mongodb store",
		},
		{
			name:    "a bad client section",
			env:     envMap{mongoURIEnv: bareURI},
			extra:   "    client: {maxPoolSize: 9999}\n",
			wantErr: optyaml.ErrSetting, wantContain: "client.maxPoolSize",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(mongoDoc(tt.extra)), nil,
				options(envMap{mongoURIEnv: bareURI}, fileMap{caPath: pemText}))
			require.NoError(t, err)

			store, err := storebuild.MongoDB(
				t.Context(),
				cfg.Connections["db"].Cloud.Mongo,
				options(tt.env, tt.files),
				tracing.Providers{},
			)

			assertStoreRefused(t, store, err, tt.wantContain, tt.wantErr)
		})
	}
}
