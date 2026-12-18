package storebuild_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	redisSetKey  = "sets/a.yaml"
	redisUser    = "planted-reader-9930"
	redisContent = "PLANTED-FLAG-CONTENT-4417"
	redisEnv     = "REDIS_PASSWORD"
	goffFile     = "goff.json"
)

func redisDoc(address, extra string) string {
	return "version: 2\nconnections:\n  r:\n    type: redis\n    addresses: [\"" + address + "\"]\n" +
		"    username: " + redisUser + "\n    password: {fromEnv: " + redisEnv + "}\n" + extra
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
			wantContain: passwordKey,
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
			assert.NotContains(t, err.Error(), redisPassword())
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
	stub.RequireAuth(redisUser, redisPassword())
	stub.Put(redisSetKey, "name: "+redisContent+"\n")
	stub.Put("goff:"+redisContent, `{"variations":{"v":"`+redisContent+`"}}`)

	opts := options(envMap{redisEnv: redisPassword()}, nil)

	cfg, err := bootstrap.Parse(
		[]byte(redisDoc(stub.Address(), "    flagFiles: [{key: goff.json, prefix: \"goff:\"}]\n")),
		nil,
		opts,
	)
	require.NoError(t, err)

	providers, sink := dialtest.NewTracing(t)

	store, err := storebuild.Redis(cfg.Connections["r"].Redis, opts, providers)
	require.NoError(t, err)

	ctx, parent := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))

	_, err = store.Get(ctx, objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)

	_, err = store.Get(ctx, objectstore.GetRequest{Key: goffFile, Limit: 1 << 20})
	require.NoError(t, err)

	_, err = store.List(ctx, objectstore.ListRequest{Prefix: "sets/"})
	require.NoError(t, err)

	parent.End()
	require.NoError(t, store.Close(context.Background()))

	dialtest.AssertClientSpans(t, sink, parent.SpanContext(), redisPassword(), redisUser, redisContent, redisSetKey)

	spans := map[string]int{}

	for _, span := range sink.Ended() {
		if span.Parent().SpanID() == parent.SpanContext().SpanID() {
			spans[span.Name()]++
		}
	}

	// the value, the flag file and the listing: each reads in a pipeline of lengths and one of values (a client span for
	// each pipeline, named by its commands), and the flag file and the listing scan; the flag file starts with the one
	// transaction that reads its sorted set
	want := map[string]int{
		"redis.pipeline strlen": 3, "redis.pipeline getrange": 3, "scan": 2,
		"redis.pipeline multi zcard zrangebyscore time role exec": 1,
	}
	assert.Equal(t, want, spans, "one client span for each command and each pipeline")
}

func redisPassword() string {
	return testsecret.Decode("UExBTlRFRC1SRURJUy1QQVNTV09SRC01NTIx")
}
