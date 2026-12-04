package storebuild_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	redisSetKey   = "sets/a.yaml"
	redisPassword = "PLANTED-REDIS-PASSWORD-5521"
	redisUser     = "planted-reader-9930"
	redisContent  = "PLANTED-FLAG-CONTENT-4417"
	redisEnv      = "REDIS_PASSWORD"
	goffFile      = "goff.json"
)

func redisDoc(address, extra string) string {
	return "version: 2\nconnections:\n  r:\n    type: redis\n    addresses: [\"" + address + "\"]\n" +
		"    username: " + redisUser + "\n    password: {fromEnv: " + redisEnv + "}\n" + extra
}

// The store of a redis connection reads with the login of the connection, over TLS with the CA bundle of the file, and
// presents its flag files.
func TestRedis_Store(t *testing.T) {
	t.Parallel()

	stub, caPEM := dialtest.StartTLSStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword)
	stub.Put(redisSetKey, "name: a\n")
	stub.Put("goff:alpha", `{"variations":{"v":1}}`)

	opts := options(envMap{redisEnv: redisPassword}, fileMap{caPath: string(caPEM)})

	cfg, err := bootstrap.Parse([]byte(redisDoc(stub.Address(),
		"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n    maxRequestsPerSecond: 5\n"+
			"    flagFiles: [{key: goff.json, prefix: \"goff:\"}]\n")), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.Redis(cfg.Connections["r"].Redis, opts, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))

	obj, err = store.Get(t.Context(), objectstore.GetRequest{Key: goffFile, Limit: 1 << 20})
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":{"variations":{"v":1}}}`, string(obj.Bytes))
}

func TestRedis_StoreFailures(t *testing.T) {
	t.Parallel()

	const tlsOn = "    tls: {enable: true, caBundleFile: /etc/ca.pem}\n"

	tests := []struct {
		name        string
		extra       string
		opts        bootstrap.LoadOptions
		wantContain string
	}{
		{
			name: "a password that is not set", extra: "", opts: options(envMap{}, fileMap{}),
			wantContain: "password",
		},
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

			cfg, err := bootstrap.Parse([]byte(redisDoc("cache.example.com:6379", tt.extra)), nil,
				options(envMap{redisEnv: "x"}, fileMap{caPath: pemText}))
			require.NoError(t, err)

			store, err := storebuild.Redis(cfg.Connections["r"].Redis, tt.opts, tracing.Providers{})

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)
			assert.NotContains(t, err.Error(), redisPassword)
		})
	}

	t.Run("a flag file that the store refuses", func(t *testing.T) {
		t.Parallel()

		conn := &bootstrap.RedisConnection{
			Addresses: []string{"cache.example.com:6379"},
			FlagFiles: []bootstrap.RedisFlagFile{{Key: "goff.yaml"}},
		}

		store, err := storebuild.Redis(conn, options(nil, nil), tracing.Providers{})

		require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
		assert.Nil(t, store)
	})
}

// The commands of the store are client spans, children of the span of the call, one for each command; neither the
// password, the user name, a key nor a value of a flag is in any span.
func TestRedis_Tracing(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword)
	stub.Put(redisSetKey, "name: "+redisContent+"\n")
	stub.Put("goff:"+redisContent, `{"variations":{"v":"`+redisContent+`"}}`)

	opts := options(envMap{redisEnv: redisPassword}, nil)

	cfg, err := bootstrap.Parse(
		[]byte(redisDoc(stub.Address(), "    flagFiles: [{key: goff.json, prefix: \"goff:\"}]\n")),
		nil,
		opts,
	)
	require.NoError(t, err)

	providers, sink := dialtest.NewTracing(t)

	store, err := storebuild.Redis(cfg.Connections["r"].Redis, opts, providers)
	require.NoError(t, err)

	ctx, parent := providers.Start(t.Context(), "test", "request", trace.SpanKindServer)

	_, err = store.Get(ctx, objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)

	_, err = store.Get(ctx, objectstore.GetRequest{Key: goffFile, Limit: 1 << 20})
	require.NoError(t, err)

	_, err = store.List(ctx, objectstore.ListRequest{Prefix: "sets/"})
	require.NoError(t, err)

	parent.End()
	require.NoError(t, store.Close(context.Background()))

	dialtest.AssertClientSpans(t, sink, parent.SpanContext(), redisPassword, redisUser, redisContent, redisSetKey)

	spans := map[string]int{}

	for _, span := range sink.Ended() {
		if span.Parent().SpanID() == parent.SpanContext().SpanID() {
			spans[span.Name()]++
		}
	}

	// the value, the flag file and the listing: each reads in a pipeline of lengths and one of values (a client span for
	// each pipeline, named by its commands), and the flag file and the listing scan
	want := map[string]int{"redis.pipeline strlen": 3, "redis.pipeline getrange": 3, "scan": 2}
	assert.Equal(t, want, spans, "one client span for each command and each pipeline")
}

// One connection serves the segments and the flags: the segment store dials it, and the flag store reads through it,
// with the same login and the same server.
func TestRedis_OneConnectionForSegmentsAndFlags(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword)
	stub.Put(redisSetKey, "name: a\n")

	opts := options(envMap{redisEnv: redisPassword}, nil)

	cfg, err := bootstrap.Parse(
		[]byte(redisDoc(stub.Address(), "    keyPrefix: \"acme:\"\n    atomic: true\n")),
		nil,
		opts,
	)
	require.NoError(t, err)

	conn := cfg.Connections["r"]

	handle, err := redisdial.New().Plan(&conn, segmentstore.Env{Secrets: opts}).Dial(t.Context())
	require.NoError(t, err)
	require.NoError(t, handle.Close())

	store, err := storebuild.Redis(conn.Redis, opts, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
}
