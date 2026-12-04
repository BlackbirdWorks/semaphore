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

	obj, err = store.Get(t.Context(), objectstore.GetRequest{Key: goffFile, Limit: 1 << 20})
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

// The flag store builds no client of its own and makes none at the start: nothing reaches the server before the first
// read, and every read after it goes through the one client that the connection's settings made.
func TestValkey_ClientIsTheConnectionsOne(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(redisSetKey, "name: a\n")

	opts := options(envMap{redisEnv: redisPassword}, nil)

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

	assert.Positive(t, hellos())

	dialed := hellos()

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, dialed, hellos(), "a later read makes no new connection")
}
