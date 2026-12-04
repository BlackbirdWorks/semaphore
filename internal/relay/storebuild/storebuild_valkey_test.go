package storebuild_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

func valkeyDoc(address, extra string) string {
	return "version: 2\nconnections:\n  v:\n    type: valkey\n    addresses: [\"" + address + "\"]\n" +
		"    username: " + redisUser + "\n    password: {fromEnv: " + redisEnv + "}\n" + extra
}

// The store of a valkey connection reads with the login of the connection, over TLS with the CA bundle of the file, and
// presents its flag files.
func TestValkey_Store(t *testing.T) {
	t.Parallel()

	stub, caPEM := dialtest.StartTLSStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword)
	stub.Put(redisSetKey, "name: a\n")
	stub.Put("goff:alpha", `{"variations":{"v":1}}`)

	opts := options(envMap{redisEnv: redisPassword}, fileMap{caPath: string(caPEM)})

	cfg, err := bootstrap.Parse([]byte(valkeyDoc(stub.Address(),
		"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n    maxRequestsPerSecond: 5\n"+
			"    flagFiles: [{key: goff.json, prefix: \"goff:\"}]\n")), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.Valkey(cfg.Connections["v"].Valkey, opts, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))

	obj, err = store.Get(t.Context(), objectstore.GetRequest{Key: "goff.json", Limit: 1 << 20})
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":{"variations":{"v":1}}}`, string(obj.Bytes))
}

// A valkey connection that cannot be built is refused with the setting named and no secret in the error.
func TestValkey_StoreFailures(t *testing.T) {
	t.Parallel()

	const tlsOn = "    tls: {enable: true, caBundleFile: /etc/ca.pem}\n"

	tests := []struct {
		name        string
		extra       string
		opts        bootstrap.LoadOptions
		wantContain string
	}{
		{name: "a password that is not set", opts: options(envMap{}, fileMap{}), wantContain: "password"},
		{
			name: "a CA bundle that cannot be read", extra: tlsOn, opts: options(envMap{redisEnv: "x"}, fileMap{}),
			wantContain: caBundleKey,
		},
		{
			name: "a CA bundle file with no certificate in it", extra: tlsOn,
			opts: options(envMap{redisEnv: "x"}, fileMap{caPath: pemText}), wantContain: caBundleKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(valkeyDoc("cache.example.com:6379", tt.extra)), nil,
				options(envMap{redisEnv: "x"}, fileMap{caPath: pemText}))
			require.NoError(t, err)

			store, err := storebuild.Valkey(cfg.Connections["v"].Valkey, tt.opts, tracing.Providers{})

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)
			assert.NotContains(t, err.Error(), redisPassword)
		})
	}
}

// Each setting of a valkey connection is translated to the setting of the redis connection that reads the same server,
// or is left to the segments.
func TestRedisOf(t *testing.T) {
	t.Parallel()

	const head = "version: 2\nconnections:\n  v:\n    type: valkey\n    addresses: [\"a:1\", \"b:2\"]\n"

	second := bootstrap.Duration(2 * time.Second)
	third := bootstrap.Duration(3 * time.Second)

	tests := []struct {
		name  string
		extra string
		want  func(t *testing.T, got *bootstrap.RedisConnection)
	}{
		{
			name: "defaults: no retry, no timeouts",
			want: func(t *testing.T, got *bootstrap.RedisConnection) {
				t.Helper()
				assert.Equal(t, []string{"a:1", "b:2"}, got.Addresses)
				require.NotNil(t, got.MaxRetries)
				assert.Equal(t, -1, *got.MaxRetries)
				assert.Nil(t, got.Timeouts)
				assert.False(t, got.Cluster)
			},
		},
		{
			name: "retry keeps the retries of go-redis", extra: "    retry: true\n",
			want: func(t *testing.T, got *bootstrap.RedisConnection) {
				t.Helper()
				assert.Nil(t, got.MaxRetries)
			},
		},
		{
			name: "connect and io timeouts", extra: "    timeouts: {connect: 2s, io: 3s}\n",
			want: func(t *testing.T, got *bootstrap.RedisConnection) {
				t.Helper()
				require.NotNil(t, got.Timeouts)
				assert.Equal(t, &second, got.Timeouts.Connect)
				assert.Equal(t, &third, got.Timeouts.Read)
				assert.Equal(t, &third, got.Timeouts.Write)
			},
		},
		{
			name: "login, tls, flag files and request limit",
			extra: "    username: u\n    tls: {enable: true, serverName: s.example}\n    maxRequestsPerSecond: 9\n" +
				"    flagFiles: [{key: g.json, prefix: \"p:\"}]\n",
			want: func(t *testing.T, got *bootstrap.RedisConnection) {
				t.Helper()
				assert.Equal(t, "u", got.Username)
				require.NotNil(t, got.TLS)
				assert.Equal(t, "s.example", got.TLS.ServerName)
				require.NotNil(t, got.MaxRequestsPerSecond)
				assert.Equal(t, 9, *got.MaxRequestsPerSecond)
				assert.Equal(t, []bootstrap.RedisFlagFile{{Key: "g.json", Prefix: "p:"}}, got.FlagFiles)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(head+tt.extra), nil, bootstrap.LoadOptions{})
			require.NoError(t, err)

			tt.want(t, storebuild.RedisOf(cfg.Connections["v"].Valkey))
		})
	}
}

// The commands of the store of a valkey connection are client spans; neither the password, the user name, a key nor a
// value of a flag is in any span.
func TestValkey_Tracing(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword)
	stub.Put(redisSetKey, "name: "+redisContent+"\n")

	opts := options(envMap{redisEnv: redisPassword}, nil)

	cfg, err := bootstrap.Parse([]byte(valkeyDoc(stub.Address(), "")), nil, opts)
	require.NoError(t, err)

	providers, sink := dialtest.NewTracing(t)

	store, err := storebuild.Valkey(cfg.Connections["v"].Valkey, opts, providers)
	require.NoError(t, err)

	ctx, parent := providers.Start(t.Context(), "test", "request", trace.SpanKindServer)

	_, err = store.Get(ctx, objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)

	parent.End()
	require.NoError(t, store.Close(context.Background()))

	dialtest.AssertClientSpans(t, sink, parent.SpanContext(), redisPassword, redisUser, redisContent, redisSetKey)
}

// One connection serves the segments and the flags: the segment store dials it with valkey-go, the flag store reads
// through it with go-redis, with the same login and the same server.
func TestValkey_OneConnectionForSegmentsAndFlags(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword)
	stub.Put(redisSetKey, "name: a\n")

	opts := options(envMap{redisEnv: redisPassword}, nil)

	cfg, err := bootstrap.Parse([]byte(valkeyDoc(stub.Address(), "    keyPrefix: \"acme:\"\n")), nil, opts)
	require.NoError(t, err)

	conn := cfg.Connections["v"]

	handle, err := valkeydial.New().Plan(&conn, segmentstore.Env{Secrets: opts}).Dial(t.Context())
	require.NoError(t, err)
	require.NoError(t, handle.Close())

	store, err := storebuild.Valkey(conn.Valkey, opts, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
}
