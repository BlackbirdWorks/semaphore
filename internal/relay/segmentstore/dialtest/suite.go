package dialtest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	segName      = "audience"
	segKey       = "aud"
	segVersion   = "aud-version"
	memberAlice  = "alice-secret-member"
	memberBob    = "bob"
	passwordEnv  = "SEGPASS"
	unreachable  = "127.0.0.1:1"
	connName     = "store"
	wantVersion  = "v:7"
	defaultBound = 100 * time.Millisecond
	setBound     = 10 * time.Millisecond
)

var errNoFile = errors.New("no such file")

// Suite describes a kind for [Run].
type Suite struct {
	// Kind is the kind under test.
	Kind segmentstore.Kind
	// Unavailable is the error that a dial of a store that cannot be reached wraps: the sentinel of the provider
	// package of the kind.
	Unavailable error
	// Settings are the settings that a connection of the kind needs besides its addresses, as the body of a YAML flow
	// mapping (a connection of the kind that fails fast, for example); may be empty.
	Settings string
}

// SecretEnv serves the password of the connections of the suite and nothing else.
func SecretEnv(name string) (string, bool) {
	if name == passwordEnv {
		return Password(), true
	}

	return "", false
}

// CABundles serves the CA bundle files of the suite: "/ca.pem" is a real certificate, "/notpem" is not PEM, and any
// other name cannot be read.
func CABundles(t *testing.T) func(string) ([]byte, error) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})

	return func(name string) ([]byte, error) {
		switch name {
		case "/ca.pem":
			return pemBytes, nil
		case "/notpem":
			return []byte("not a certificate"), nil
		}

		return nil, errNoFile
	}
}

// Connection parses one connection named "store" of the kind: its addresses, the settings of the suite, and extra
// (more settings, may be empty).
func Connection(t *testing.T, suite Suite, address, extra string) *bootstrap.Connection {
	t.Helper()

	var body strings.Builder

	_, _ = body.WriteString("type: " + suite.Kind.Type() + ", addresses: [\"" + address + "\"]")

	for _, part := range []string{suite.Settings, extra} {
		if part != "" {
			_, _ = body.WriteString(", " + part)
		}
	}

	cfg, err := bootstrap.Parse([]byte("version: 2\nconnections:\n  "+connName+": {"+body.String()+"}\n"), nil,
		bootstrap.LoadOptions{
			LookupEnv:          SecretEnv,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		})
	require.NoError(t, err)

	conn := cfg.Connections[connName]

	return &conn
}

// servedBound is the lookupTimeout of every connection that a case dials to be served by a stub. Those cases prove
// that a dialled store answers (and what it reports), not the bound of a lookup, so the bound is wide: on a loaded race
// runner the first command after a (TLS) handshake is cut at the default 100ms, because the handshake of a cold
// connection runs inside the deadline of that command. Only the cases that assert the bound (runPlan, and the 10ms and
// 50ms rows of the connection tests) use [Connection] and keep their own.
const servedBound = "lookupTimeout: 10s"

// ServedConnection is [Connection] with the wide bound of the cases that serve lookups.
func ServedConnection(t *testing.T, suite Suite, address, extra string) *bootstrap.Connection {
	t.Helper()

	if extra != "" {
		extra += ", "
	}

	return Connection(t, suite, address, extra+servedBound)
}

// NewTracing returns tracing providers that record into the returned recorder; they are shut down with the test.
func NewTracing(t *testing.T) (tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return tracing.New(provider, nil, nil), sink
}

// Run runs the cases that every kind of segment store passes, as subtests of t.
func Run(t *testing.T, suite Suite) {
	t.Helper()

	t.Run("Type", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, suite.Kind.Type(), Connection(t, suite, unreachable, "").Type())
	})

	t.Run("Capabilities", func(t *testing.T) {
		t.Parallel()

		caps := suite.Kind.Capabilities()

		assert.True(t, caps.Serves())
		assert.True(t, segment.SupportsMode(&caps, segment.ModeLookup))
		assert.True(t, segment.SupportsMode(&caps, segment.ModeSnapshot))
		assert.NoError(t, segment.RequireVersioner(segName, suite.Kind.Type(), &caps))
	})

	t.Run("Plan", func(t *testing.T) { runPlan(t, suite) })
	t.Run("Dial_Refused", func(t *testing.T) { runRefused(t, suite) })
	t.Run("Dial_Serves", func(t *testing.T) { runServes(t, suite) })
	t.Run("Dial_Traced", func(t *testing.T) { runTraced(t, suite) })
	t.Run("Dial_TLS", func(t *testing.T) { runTLS(t, suite) })
}

const (
	// WaitFor is the bound of a wait of a test for an outcome that must come.
	WaitFor = 10 * time.Second
	// Tick is the retry interval of the dial loop in the tests.
	Tick = 5 * time.Millisecond
)

// StateOf is the state of the connection of that name, empty for a name that has none.
func StateOf(conns *segmentstore.Connections, name string) string {
	for _, state := range conns.States() {
		if state.Name == name {
			return state.State
		}
	}

	return ""
}

// Kinds are the kinds of the arguments by type.
func Kinds(t *testing.T, kinds ...segmentstore.Kind) segmentstore.Kinds {
	t.Helper()

	out, err := segmentstore.NewKinds(kinds...)
	require.NoError(t, err)

	return out
}

// Password returns the secret of the connections of the suite: it must be in no error and in no span.
func Password() string {
	return testsecret.Decode("czNjcjN0LXBhc3M=")
}
