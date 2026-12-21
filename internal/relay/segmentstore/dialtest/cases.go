package dialtest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// served is a connection of the suite that is dialled and bound.
type served struct {
	handle  segmentstore.Handle
	binding *segmentruntime.Binding
}

// plan is the plan of the kind for the connection, with the secrets and the CA bundles of the suite.
func plan(
	t *testing.T, suite Suite, conn *bootstrap.Connection, providers tracing.Providers,
) segmentstore.Plan {
	t.Helper()

	return suite.Kind.Plan(conn, &segmentstore.Env{
		Tracing: providers,
		Secrets: bootstrap.LoadOptions{
			LookupEnv:          SecretEnv,
			ReadFile:           CABundles(t),
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
	})
}

// runPlan: the lookup bound is the lookupTimeout of the connection (100ms when unset), a connection that is not of
// the kind has no plan, and the dial bound is positive.
func runPlan(t *testing.T, suite Suite) {
	t.Helper()
	t.Parallel()

	tests := []struct {
		name            string
		extra           string
		wantLookupBound time.Duration
	}{
		{name: "the default", extra: "", wantLookupBound: defaultBound},
		{name: "set", extra: "lookupTimeout: 10ms", wantLookupBound: setBound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := plan(t, suite, Connection(t, suite, unreachable, tt.extra), tracing.Providers{})

			assert.NotNil(t, got.Dial)
			assert.Equal(t, tt.wantLookupBound, got.LookupBound)
			assert.Positive(t, got.DialBound)
		})
	}

	t.Run("a connection of another type", func(t *testing.T) {
		t.Parallel()

		got := plan(t, suite, &bootstrap.Connection{}, tracing.Providers{})

		assert.Nil(t, got.Dial)
		assert.Zero(t, got.DialBound)
		assert.Zero(t, got.LookupBound)
	})
}

// runRefused: a dial that cannot succeed is an error that says its class only, and the password is in no error.
func runRefused(t *testing.T, suite Suite) {
	t.Helper()
	t.Parallel()

	tests := []struct {
		name      string
		extra     string
		wantIs    error
		wantInErr string
	}{
		{name: "unreachable", extra: "password: {fromEnv: SEGPASS}", wantIs: suite.Unavailable},
		{
			name:   "unreachable with TLS",
			extra:  "password: {fromEnv: SEGPASS}, tls: {enable: true}",
			wantIs: suite.Unavailable,
		},
		{
			name:   "unreachable with a CA bundle",
			extra:  "tls: {enable: true, serverName: x, caBundleFile: /ca.pem}",
			wantIs: suite.Unavailable,
		},
		{
			name:      "unreadable CA bundle",
			extra:     "tls: {enable: true, caBundleFile: /no/such/ca.pem}",
			wantIs:    errNoFile,
			wantInErr: "tls.caBundleFile",
		},
		{
			name:   "CA bundle that is not PEM",
			extra:  "tls: {enable: true, caBundleFile: /notpem}",
			wantIs: dialkit.ErrNoCertificate,
		},
		{name: "unset password", extra: "password: {fromEnv: MISSING}", wantInErr: "password"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := plan(t, suite, Connection(t, suite, unreachable, tt.extra), tracing.Providers{})

			handle, err := got.Dial(t.Context())
			require.Error(t, err)
			assert.Nil(t, handle)

			if tt.wantIs != nil {
				require.ErrorIs(t, err, tt.wantIs)
			}

			assert.Contains(t, err.Error(), tt.wantInErr)
			assert.NotContains(t, err.Error(), Password())
			assert.NotContains(t, err.Error(), unreachable, "the address of the store is not in the error")
		})
	}
}

// bind binds the one segment of the suite on the handle.
func bind(t *testing.T, handle segmentstore.Handle) *segmentruntime.Binding {
	t.Helper()

	binding, err := handle.Bind([]segmentruntime.BoundDefinition{
		{Name: segName, Key: segKey, VersionKey: segVersion, Layout: segment.LayoutSet},
	})
	require.NoError(t, err)
	require.NotNil(t, binding.Provider)
	require.NotNil(t, binding.Versioner)
	require.NotNil(t, binding.Source)

	return binding
}

// serve dials the stub through the plan of the kind and binds the segment.
func serve(t *testing.T, suite Suite, providers tracing.Providers) served {
	t.Helper()

	stub := StartStub(t, map[string][]string{segKey: {memberAlice}}, map[string]string{segVersion: "7"})
	// these tests prove that a dialled store serves and is traced, not the bound of a lookup (runPlan owns it)
	conn := ServedConnection(t, suite, stub.Address(), "password: {fromEnv: SEGPASS}")

	handle, err := plan(t, suite, conn, providers).Dial(t.Context())
	require.NoError(t, err)

	return served{handle: handle, binding: bind(t, handle)}
}

// runServes: a dial of a store that answers gives a handle that binds the segment, answers the lookups and the
// version, and is closed once; with tracing off and on.
func runServes(t *testing.T, suite Suite) {
	t.Helper()
	t.Parallel()

	traced, _ := NewTracing(t)

	tests := []struct {
		providers tracing.Providers
		name      string
	}{
		{name: "without tracing", providers: tracing.Providers{}},
		{name: "with tracing", providers: traced},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := serve(t, suite, tt.providers)

			lookups := []segment.Lookup{{Segment: segName, ID: memberAlice}, {Segment: segName, ID: memberBob}}
			require.NoError(t, got.binding.Provider.Contains(t.Context(), lookups))
			assert.Equal(t, []segment.State{segment.Member, segment.NotMember},
				[]segment.State{lookups[0].State, lookups[1].State})

			version, err := got.binding.Versioner.Version(t.Context(), segName)
			require.NoError(t, err)
			assert.Equal(t, wantVersion, version)

			require.NoError(t, got.handle.Close())
		})
	}
}

// runTraced: with tracing on, the commands of a lookup are client spans, children of the span of the call, and neither
// the password nor a member (a value of a command) is in any span.
func runTraced(t *testing.T, suite Suite) {
	t.Helper()
	t.Parallel()

	providers, sink := NewTracing(t)
	got := serve(t, suite, providers)

	callCtx, parent := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
	lookups := []segment.Lookup{{Segment: segName, ID: memberAlice}}
	require.NoError(t, got.binding.Provider.Contains(callCtx, lookups))
	parent.End()

	require.NoError(t, got.handle.Close())

	AssertClientSpans(t, sink, parent.SpanContext(), Password(), memberAlice)
}

// AssertClientSpans checks the spans that the sink recorded: the spans that are children of parent exist, are client
// spans of the trace of parent, and no span carries one of the secrets in any text.
func AssertClientSpans(t *testing.T, sink *tracetest.SpanRecorder, parent trace.SpanContext, secrets ...string) {
	t.Helper()

	var children []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Parent().SpanID() == parent.SpanID() {
			children = append(children, span)
		}
	}

	require.NotEmpty(t, children, "the commands of the call are children of its span")

	for _, span := range children {
		assert.Equal(t, trace.SpanKindClient, span.SpanKind())
		assert.Equal(t, parent.TraceID(), span.SpanContext().TraceID())
	}

	for _, text := range allText(sink.Ended()) {
		for _, secret := range secrets {
			assert.NotContains(t, text, secret)
		}
	}
}

// allText is every string that the spans carry: names, statuses, attribute keys and values, events.
func allText(spans []sdktrace.ReadOnlySpan) []string {
	var texts []string

	for _, span := range spans {
		texts = append(texts, span.Name(), span.Status().Description)

		for _, kv := range span.Attributes() {
			texts = append(texts, string(kv.Key), kv.Value.String())
		}

		for _, event := range span.Events() {
			texts = append(texts, event.Name)

			for _, kv := range event.Attributes {
				texts = append(texts, kv.Value.String())
			}
		}
	}

	return texts
}

// runTLS: over TLS a store whose certificate is signed by the CA of the bundle is dialled and serves, and one signed
// by another CA is refused with the class of a certificate that was not verified.
func runTLS(t *testing.T, suite Suite) {
	t.Helper()
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		caFile  string
	}{
		{name: "the CA of the store", caFile: "/stub-ca.pem"},
		{name: "another CA", caFile: "/ca.pem", wantErr: dialkit.ErrCertificate},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub, caPEM := StartTLSStub(
				t,
				map[string][]string{segKey: {memberAlice}},
				map[string]string{segVersion: "7"},
			)
			bundles := CABundles(t)

			secrets := bootstrap.LoadOptions{
				LookupEnv: SecretEnv,
				ReadFile: func(name string) ([]byte, error) {
					if name == "/stub-ca.pem" {
						return caPEM, nil
					}

					return bundles(name)
				},
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}

			conn := ServedConnection(
				t,
				suite,
				stub.Address(),
				"password: {fromEnv: SEGPASS}, tls: {enable: true, caBundleFile: "+tt.caFile+"}",
			)

			handle, err := suite.Kind.Plan(conn, &segmentstore.Env{Secrets: secrets}).Dial(t.Context())
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, handle)
				assert.NotContains(t, err.Error(), Password())
				// the check tells a certificate that was not verified from any other failure, on every client library
				assert.Equal(t, connectcheck.ClassTLS, connectcheck.ClassOf(err))

				return
			}

			require.NoError(t, err)

			binding := bind(t, handle)
			lookups := []segment.Lookup{{Segment: segName, ID: memberAlice}, {Segment: segName, ID: memberBob}}
			require.NoError(t, binding.Provider.Contains(t.Context(), lookups))
			assert.Equal(t, []segment.State{segment.Member, segment.NotMember},
				[]segment.State{lookups[0].State, lookups[1].State})
			require.NoError(t, handle.Close())
		})
	}
}
