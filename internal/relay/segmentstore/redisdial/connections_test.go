package redisdial_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	stateError     = "error"
	stateConnected = "connected"
	segAudience    = "audience"
	memberAlice    = "alice"
	tracedMember   = "alice-secret-member"
	noPermReply    = "-NOPERM this user has no permissions to run the command\r\n"
	probeNoPerm    = "-NOPERM this user has no permissions to run the 'ping' command\r\n"
)

// runLoop runs the dial loop of conns until the test ends, and returns the function that ends it and waits for it.
func runLoop(t *testing.T, conns *segmentstore.Connections) func() {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	return func() {
		cancel()
		<-done
	}
}

// The real dialer of the kind: a redis dial probes the store once (go-redis connects on the first command), so an
// unreachable store is an error state, retried; a CA bundle that cannot be read is an error state too.
func TestConnectionsDialKinds(t *testing.T) {
	t.Parallel()

	const doc = `version: 2
connections:
  cache: {type: redis, addresses: ["127.0.0.1:1"], password: {fromEnv: SEGPASS}, tls: {enable: true}}
  tuned: {type: redis, addresses: ["127.0.0.1:1"], db: 2, maxRetries: -1, poolSize: 4, lookupTimeout: 50ms,
    keyPrefix: "p:", atomic: true, timeouts: {connect: 1s, read: 1s, write: 1s}}
  nopass: {type: redis, addresses: ["127.0.0.1:1"], password: {fromEnv: MISSING}}
  notpem: {type: redis, addresses: ["127.0.0.1:1"], tls: {enable: true, caBundleFile: /notpem}}
  badca: {type: redis, addresses: ["127.0.0.1:1"], tls: {enable: true, caBundleFile: /no/such/ca.pem}}
`

	tests := []struct {
		name      string
		conn      string
		wantState string
	}{
		{name: "redis unreachable", conn: "cache", wantState: stateError},
		{name: "unreadable CA bundle", conn: "badca", wantState: stateError},
		{name: "redis with settings, unreachable", conn: "tuned", wantState: stateError},
		{name: "unset password", conn: "nopass", wantState: stateError},
		{name: "CA bundle that is not PEM", conn: "notpem", wantState: stateError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			secrets := bootstrap.LoadOptions{
				LookupEnv:          dialtest.SecretEnv,
				ReadFile:           dialtest.CABundles(t),
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}

			cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
			require.NoError(t, err)

			conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
				Kinds: dialtest.Kinds(t, redisdial.New()), RetryInterval: time.Hour, Secrets: secrets,
			})

			binding, err := conns.Bind(
				tt.conn,
				[]segmentruntime.BoundDefinition{{Name: segAudience}},
			)
			require.NoError(t, err)

			stop := runLoop(t, conns)

			require.Eventually(t, func() bool { return dialtest.StateOf(conns, tt.conn) == tt.wantState },
				dialtest.WaitFor, dialtest.Tick)

			assert.NotNil(t, binding.Provider)

			stop()
			require.NoError(t, conns.Shutdown(t.Context()))
		})
	}
}

// A redis store is connected when it answers the probe, with any reply (the documented read-only ACL has no PING), and
// an error, retried, while it cannot be reached; it connects without a restart when the store appears.
func TestConnectionsRedisProbe(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Answer("")

	doc := "version: 2\nconnections:\n  control: {type: file, path: /tmp/control}\n  probe: {type: redis, addresses: [\"" +
		stub.Address() + "\"], timeouts: {connect: 1s, read: 1s, write: 1s}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
		Kinds: dialtest.Kinds(t, redisdial.New()), RetryInterval: dialtest.Tick,
	})

	binding, err := conns.Bind("probe", []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	stop := runLoop(t, conns)

	require.Eventually(t, func() bool { return dialtest.StateOf(conns, "probe") == stateError },
		dialtest.WaitFor, dialtest.Tick, "a store that closes the connection is an error, retried")

	stub.Answer(probeNoPerm)

	require.Eventually(t, func() bool { return dialtest.StateOf(conns, "probe") == stateConnected },
		dialtest.WaitFor, dialtest.Tick, "a permission error is a reply of the store: it is reachable")

	// the lookups reach the store, which refuses them: not answered, and the provider says why
	lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}
	require.Error(t, binding.Provider.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Unknown, lookups[0].State)

	reporter := binding.Provider.Capabilities().Health
	require.NotNil(t, reporter)
	assert.NotEmpty(t, reporter.Health().Failure)

	stop()
	require.NoError(t, conns.Shutdown(t.Context()))
}

// With tracing on, the commands of a Redis connection are client spans, children of the span of the call, and neither
// the password nor a member (a value of the command) is in any span.
func TestConnectionsRedisTracing(t *testing.T) {
	t.Parallel()

	providers, sink := dialtest.NewTracing(t)
	stub := dialtest.StartStub(t, nil, nil)
	stub.Answer(noPermReply)

	doc := "version: 2\nconnections:\n  probe: {type: redis, addresses: [\"" + stub.Address() + "\"], " +
		"password: {fromEnv: SEGPASS}, timeouts: {connect: 1s, read: 1s, write: 1s}}\n"

	secrets := bootstrap.LoadOptions{
		LookupEnv:          dialtest.SecretEnv,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
		Kinds: dialtest.Kinds(t, redisdial.New()), RetryInterval: dialtest.Tick, Tracing: &providers,
		Secrets: secrets,
	})

	binding, err := conns.Bind("probe", []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	stop := runLoop(t, conns)

	require.Eventually(t, func() bool { return dialtest.StateOf(conns, "probe") == stateConnected },
		dialtest.WaitFor, dialtest.Tick)

	callCtx, parent := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
	lookups := []segment.Lookup{{Segment: segAudience, ID: tracedMember}}
	require.Error(t, binding.Provider.Contains(callCtx, lookups))
	parent.End()

	stop()
	require.NoError(t, conns.Shutdown(t.Context()))

	dialtest.AssertClientSpans(t, sink, parent.SpanContext(), dialtest.Password(), tracedMember)
}
