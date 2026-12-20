package valkeydial_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	stateError     = "error"
	segAudience    = "audience"
	segKey         = "aud"
	segVersion     = "aud-version"
	memberAlice    = "alice"
	stubNoPerm     = "-NOPERM this user has no permissions to run the command\r\n"
	suiteSettings  = "forceSingleClient: true"
	connectedState = "connected"
)

// valkeyConn parses the connection "store" of a bootstrap file that holds only it.
func valkeyConn(t *testing.T, body string) *bootstrap.Connection {
	t.Helper()

	cfg, err := bootstrap.Parse(
		[]byte("version: 2\nconnections:\n  store: {type: valkey, "+body+"}\n"), nil,
		bootstrap.LoadOptions{
			LookupEnv:          dialtest.SecretEnv,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
	)
	require.NoError(t, err)

	conn := cfg.Connections["store"]

	return &conn
}

// The cases that every kind of segment store passes.
func TestDialer(t *testing.T) {
	t.Parallel()

	dialtest.Run(t, dialtest.Suite{
		Kind: valkeydial.New(), Unavailable: valkeysegment.ErrUnavailable, Settings: suiteSettings,
	})
}

// A valkey connection is a connection of type valkey, and serves what the provider package says.
func TestDialer_Type(t *testing.T) {
	t.Parallel()

	kind := valkeydial.New()

	assert.Equal(t, bootstrap.TypeValkey, kind.Type())
	assert.Equal(t, valkeysegment.Capabilities(), kind.Capabilities())
}

// The dial bound is timeouts.connect, 5s when unset (valkey-go connects when the client is created, with no probe).
func TestDialer_Plan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		body          string
		wantDialBound time.Duration
	}{
		{name: "default", body: oneAddress, wantDialBound: dialkit.DefaultDialBound},
		{name: "set", body: `addresses: ["a:1"], timeouts: {connect: 1s}`, wantDialBound: time.Second},
		{name: "io only", body: `addresses: ["a:1"], timeouts: {io: 1s}`, wantDialBound: dialkit.DefaultDialBound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plan := valkeydial.New().Plan(valkeyConn(t, tt.body), &segmentstore.Env{})

			assert.Equal(t, tt.wantDialBound, plan.DialBound)
		})
	}
}

// ClientOption carries the addresses, the credentials, TLS, the pipelining and the timeouts of the connection to
// valkey-go, and the lookup timeout that the provider is given.
func TestClientOption(t *testing.T) {
	t.Parallel()

	secrets := bootstrap.LoadOptions{
		LookupEnv:          dialtest.SecretEnv,
		ReadFile:           dialtest.CABundles(t),
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
	defaultWrite := valkeysegment.DefaultConnWriteTimeout(bootstrap.DefaultLookupTimeout)

	tests := []struct {
		wantUser            string
		body                string
		name                string
		wantPassword        string
		wantWrite           time.Duration
		wantTimeout         time.Duration
		wantDial            time.Duration
		wantBlocking        int
		wantErr             bool
		wantSingle          bool
		wantRetryDisabled   bool
		wantAlwaysPipelined bool
		wantTLS             bool
	}{
		{
			name: "defaults (pipelining auto)", body: `addresses: ["a:1"]`, wantTimeout: bootstrap.DefaultLookupTimeout,
			wantWrite: defaultWrite, wantBlocking: math.MaxInt, wantRetryDisabled: true,
		},
		{
			name: "credentials and settings",
			body: `addresses: ["a:1"], username: u, password: {fromEnv: SEGPASS}, forceSingleClient: true, retry: {}, ` +
				`pipelining: auto, blockingPipeline: 7, lookupTimeout: 50ms, timeouts: {connect: 1s, io: 2s}`,
			wantUser:     "u",
			wantPassword: dialtest.Password(),
			wantSingle:   true,
			wantBlocking: 7,
			wantTimeout:  50 * time.Millisecond,
			wantWrite:    2 * time.Second,
			wantDial:     time.Second,
		},
		{
			name: "retry attempts 0 retries nothing", body: `addresses: ["a:1"], retry: {attempts: 0}`,
			wantTimeout: bootstrap.DefaultLookupTimeout, wantWrite: defaultWrite, wantBlocking: math.MaxInt,
			wantRetryDisabled: true,
		},
		{
			name: "retry with attempts and backoff", body: `addresses: ["a:1"], retry: {attempts: 5, backoff: 50ms}`,
			wantTimeout: bootstrap.DefaultLookupTimeout, wantWrite: defaultWrite, wantBlocking: math.MaxInt,
		},
		{
			name:                "pipelining always",
			body:                `addresses: ["a:1"], pipelining: always`,
			wantTimeout:         bootstrap.DefaultLookupTimeout,
			wantWrite:           defaultWrite,
			wantBlocking:        math.MaxInt,
			wantRetryDisabled:   true,
			wantAlwaysPipelined: true,
		},
		{
			name: "connect only", body: `addresses: ["a:1"], timeouts: {connect: 1s}`,
			wantTimeout: bootstrap.DefaultLookupTimeout, wantWrite: defaultWrite, wantDial: time.Second,
			wantBlocking: math.MaxInt, wantRetryDisabled: true,
		},
		{
			name: "TLS", body: `addresses: ["a:1"], tls: {enable: true, serverName: x, caBundleFile: /ca.pem}`,
			wantTimeout: bootstrap.DefaultLookupTimeout, wantWrite: defaultWrite, wantBlocking: math.MaxInt,
			wantRetryDisabled: true, wantTLS: true,
		},
		{name: "unset password", body: `addresses: ["a:1"], password: {fromEnv: MISSING}`, wantErr: true},
		{
			name: "unreadable CA bundle", body: `addresses: ["a:1"], tls: {enable: true, caBundleFile: /nowhere}`,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conn := valkeyConn(t, tt.body)

			opt, timeout, err := valkeydial.ClientOption(conn.Valkey, secrets)
			if tt.wantErr {
				require.Error(t, err)
				assert.Zero(t, timeout)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, []string{"a:1"}, opt.InitAddress)
			assert.Equal(t, tt.wantUser, opt.Username)
			assert.Empty(t, opt.Password, "the password is given by the function, read again at each connection")

			if tt.wantPassword == "" {
				assert.Nil(t, opt.AuthCredentialsFn)
			} else {
				require.NotNil(t, opt.AuthCredentialsFn)

				got, fnErr := opt.AuthCredentialsFn(valkey.AuthCredentialsContext{})
				require.NoError(t, fnErr)
				assert.Equal(t, valkey.AuthCredentials{Username: tt.wantUser, Password: tt.wantPassword}, got)
			}

			assert.Equal(t, tt.wantTimeout, timeout)
			assert.Equal(t, tt.wantWrite, opt.ConnWriteTimeout)
			assert.Equal(t, tt.wantDial, opt.Dialer.Timeout)
			assert.Equal(t, tt.wantBlocking, opt.BlockingPipeline)
			assert.Equal(t, tt.wantSingle, opt.ForceSingleClient)
			assert.Equal(t, tt.wantRetryDisabled, opt.DisableRetry)
			assert.Equal(t, tt.wantAlwaysPipelined, opt.AlwaysPipelining)
			assert.True(t, opt.DisableCache, "the lookups are never cached by the client")
			assert.Equal(t, tt.wantTLS, opt.TLSConfig != nil)
		})
	}
}

// A handle closes once without an error, and a binding of no definition serves nothing.
func TestHandle(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	plan := valkeydial.New().Plan(valkeyConn(t, `addresses: ["`+stub.Address()+`"], forceSingleClient: true`),
		&segmentstore.Env{})

	handle, err := plan.Dial(t.Context())
	require.NoError(t, err)

	binding, err := handle.Bind(nil)
	require.NoError(t, err)
	assert.NotNil(t, binding.Provider)

	require.NoError(t, handle.Close())
}

// A Valkey connection is dialled with the client of valkeyotel when tracing is on; the stub does not speak the
// protocol of the handshake, so the dial fails, with the class of the failure only.
func TestConnectionsValkeyTracing(t *testing.T) {
	t.Parallel()

	providers, _ := dialtest.NewTracing(t)
	stub := dialtest.StartStub(t, nil, nil)
	stub.Answer(stubNoPerm)

	doc := "version: 2\nconnections:\n  fast: {type: valkey, addresses: [\"" + stub.Address() + "\"], " +
		"forceSingleClient: true, timeouts: {connect: 1s, io: 1s}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
		Kinds: dialtest.Kinds(t, valkeydial.New()), RetryInterval: dialtest.Tick, Tracing: &providers,
	})

	_, err = conns.Bind("fast", []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(t, func() bool { return dialtest.StateOf(conns, "fast") == stateError },
		dialtest.WaitFor, dialtest.Tick)

	cancel()
	<-done
	require.NoError(t, conns.Shutdown(t.Context()))
	assert.NotContains(t, dialtest.StateOf(conns, "fast"), dialtest.Password())
}

// The dial loop of the relay serves a valkey connection that answers: it is connected, and the lookups of a bound
// generation are answered.
func TestConnectionsValkeyServesStub(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, map[string][]string{segKey: {memberAlice}}, map[string]string{segVersion: "7"})

	doc := "version: 2\nconnections:\n  store: {type: valkey, addresses: [\"" + stub.Address() + "\"], " +
		"forceSingleClient: true}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
		Kinds: dialtest.Kinds(t, valkeydial.New()), RetryInterval: dialtest.Tick,
	})

	binding, err := conns.Bind("store", []segmentruntime.BoundDefinition{
		{Name: segAudience, Key: segKey, VersionKey: segVersion, Layout: segment.LayoutSet},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(t, func() bool { return dialtest.StateOf(conns, "store") == connectedState },
		dialtest.WaitFor, dialtest.Tick)

	lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}, {Segment: segAudience, ID: "bob"}}
	require.NoError(t, binding.Provider.Contains(t.Context(), lookups))

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember},
		[]segment.State{lookups[0].State, lookups[1].State})

	cancel()
	<-done
	require.NoError(t, conns.Shutdown(t.Context()))
	assert.Equal(t, "closed", dialtest.StateOf(conns, "store"))
}

// A binding of a Valkey connection reads the metadata of the segment writer for the definitions that ask for it, and
// reads nothing when none does.
func TestHandleBindsTheMetadataReader(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	plan := valkeydial.New().Plan(valkeyConn(t, `addresses: ["`+stub.Address()+`"], forceSingleClient: true`),
		&segmentstore.Env{})

	handle, err := plan.Dial(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, handle.Close()) })

	binding, err := handle.Bind([]segmentruntime.BoundDefinition{
		{Name: segAudience, Key: segKey, Layout: segment.LayoutSet},
	})
	require.NoError(t, err)
	require.NotNil(t, binding.Meta)
	require.NoError(t, binding.Meta.RefreshMeta(t.Context()), "no definition follows it: nothing is read")

	_, found := binding.Meta.MetaOf(segAudience)
	assert.False(t, found)

	followed, err := handle.Bind([]segmentruntime.BoundDefinition{
		{Name: segAudience, Key: segKey, Layout: segment.LayoutSet, MetaVersion: true},
	})
	require.NoError(t, err)

	version, err := followed.Versioner.Version(t.Context(), segAudience)
	require.ErrorIs(t, err, segment.ErrNoVersion, "no metadata read yet")
	assert.Empty(t, version)
}

// A store that never answers does not hold a lookup for ever: with no lookupTimeout the default of the connection
// (100ms) bounds the call, and with one the setting does. The call ends as a timeout and every lookup is unknown, which
// the rule of the segment answers by its onError. The timeouts of the connection itself are set far above the bound
// (30s), so that a call that returns at once tells the bound of the lookup from the timeout of the connection: it
// returns while the store still holds the command, long before the connection would give up.
func TestHandle_LookupOfAHungStoreEndsAsATimeout(t *testing.T) {
	t.Parallel()

	const connectionTimeout = 30 * time.Second

	tests := []struct {
		name string
		body string
	}{
		{name: "no lookupTimeout: the default", body: ""},
		{name: "lookupTimeout set", body: ", lookupTimeout: 40ms"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			body := `addresses: ["` + stub.Address() + `"], forceSingleClient: true, timeouts: {io: ` +
				connectionTimeout.String() + `}` + tt.body
			plan := valkeydial.New().Plan(valkeyConn(t, body), &segmentstore.Env{})

			handle, err := plan.Dial(t.Context())
			require.NoError(t, err)

			binding, err := handle.Bind([]segmentruntime.BoundDefinition{
				{Name: segAudience, Key: segKey, Layout: segment.LayoutSet},
			})
			require.NoError(t, err)

			// the store holds every lookup command until the test ends: registered after the handle, so it runs first
			gate := make(chan struct{})

			t.Cleanup(func() {
				close(gate)
				assert.NoError(t, handle.Close())
			})

			for _, name := range []string{"MULTI", "EXISTS", "SMISMEMBER"} {
				stub.Before(name, func() { <-gate })
			}

			lookups := []segment.Lookup{{Segment: segAudience, ID: "alice"}}

			started := time.Now()
			err = binding.Provider.Contains(t.Context(), lookups)
			elapsed := time.Since(started)

			require.ErrorIs(t, err, valkeysegment.ErrTimeout)
			assert.Less(t, elapsed, connectionTimeout/2, "the bound of the lookup ended the call, not the connection")
			assert.Equal(t, []segment.State{segment.Unknown}, []segment.State{lookups[0].State})
		})
	}
}

// A client that cannot dial says why in the class of the dial: a closed port is refused, with and without
// forceSingleClient (the first dial error is the one that is told, never a plain error of the client after it).
func TestDialer_RefusedDialIsClassified(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"forced single client": ", forceSingleClient: true",
		"detected topology":    "",
	}

	for name, extra := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			addr := testhelpers.RefusedAddr(t)

			conn := valkeyConn(t, `addresses: ["`+addr+`"]`+extra)

			_, dialErr := valkeydial.Dialer(conn.Valkey, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}, tracing.Providers{})()
			require.Error(t, dialErr)
			assert.Equal(t, connectcheck.ClassRefused, connectcheck.ClassOf(dialErr))
		})
	}
}
