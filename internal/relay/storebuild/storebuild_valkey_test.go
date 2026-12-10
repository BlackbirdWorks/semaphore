package storebuild_test

import (
	"context"
	"strings"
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

// passwordKey is the setting that an error about a password names.

func valkeyDoc(address, extra string) string {
	return "version: 2\nconnections:\n  v:\n    type: valkey\n    addresses: [\"" + address + "\"]\n" +
		"    username: " + redisUser + "\n    password: {fromEnv: " + redisEnv + "}\n" + extra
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
		{name: "a password that is not set", opts: options(envMap{}, fileMap{}), wantContain: passwordKey()},
		{name: "a password that is empty", opts: options(envMap{redisEnv: ""}, fileMap{}), wantContain: passwordKey()},
		{
			name:        "a password of white space",
			opts:        options(envMap{redisEnv: " \n"}, fileMap{}),
			wantContain: passwordKey(),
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

			cfg, err := bootstrap.Parse([]byte(valkeyDoc("cache.example.com:6379", tt.extra)), nil,
				options(envMap{redisEnv: "x"}, fileMap{caPath: pemText}))
			require.NoError(t, err)

			store, err := storebuild.Valkey(cfg.Connections["v"].Valkey, tt.opts, tracing.Providers{})

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)
			assert.NotContains(t, err.Error(), redisPassword())
		})
	}
}

// The commands of the store of a valkey connection are client spans; neither the password, the user name, a key nor a
// value of a flag is in any span.
func TestValkey_Tracing(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth(redisUser, redisPassword())
	stub.Put(redisSetKey, "name: "+redisContent+"\n")

	opts := options(envMap{redisEnv: redisPassword()}, nil)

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

	dialtest.AssertClientSpans(t, sink, parent.SpanContext(), redisPassword(), redisUser, redisContent, redisSetKey)
}

// The flag store connects at its first read, not at the start: nothing reaches the server before it. That it makes one
// client in all is the row of the store (TestValkeyStore_OneClientForEveryRead); valkey-go opens more connections by
// itself as it needs them, so the number of them is not asserted here.
func TestValkey_ConnectsAtTheFirstRead(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(redisSetKey, "name: a\n")

	opts := options(envMap{redisEnv: redisPassword()}, nil)

	cfg, err := bootstrap.Parse(
		[]byte(valkeyDoc(stub.Address(), "    pipelining: auto\n    forceSingleClient: true\n")), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.Valkey(cfg.Connections["v"].Valkey, opts, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	hellos := func() int {
		count := 0

		for _, args := range stub.Commands() {
			if strings.EqualFold(args[0], "HELLO") {
				count++
			}
		}

		return count
	}

	assert.Zero(t, hellos(), "no connection before the first read")

	for range 3 {
		_, err = store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
		require.NoError(t, err)
	}

	assert.Positive(t, hellos(), "the client connects at the first read")
}

func passwordKey() string {
	return testsecret.Decode("cGFzc3dvcmQ=")
}
