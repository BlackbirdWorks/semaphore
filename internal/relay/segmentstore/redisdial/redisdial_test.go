package redisdial_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

const (
	addrA  = "a:1"
	segKey = "aud"
)

// redisConn parses the connection "store" of a bootstrap file that holds only it.
func redisConn(t *testing.T, body string) *bootstrap.Connection {
	t.Helper()

	cfg, err := bootstrap.Parse(
		[]byte("version: 2\nconnections:\n  store: {type: redis, "+body+"}\n"),
		nil,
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

	dialtest.Run(t, dialtest.Suite{Kind: redisdial.New(), Unavailable: redissegment.ErrUnavailable})
}

// A redis connection is a connection of type redis, and serves what the provider package says.
func TestDialer_Type(t *testing.T) {
	t.Parallel()

	kind := redisdial.New()

	assert.Equal(t, bootstrap.TypeRedis, kind.Type())
	assert.Equal(t, redissegment.Capabilities(), kind.Capabilities())
}

// The dial bound is timeouts.connect (5s when unset) plus timeouts.read (3s when unset), for the probe that follows
// the dial.
func TestDialer_Plan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		body          string
		wantDialBound time.Duration
	}{
		{
			name:          "defaults",
			body:          `addresses: ["a:1"]`,
			wantDialBound: dialkit.DefaultDialBound + dialkit.DefaultReadBound,
		},
		{
			name:          "both set",
			body:          `addresses: ["a:1"], timeouts: {connect: 1s, read: 2s}`,
			wantDialBound: 3 * time.Second,
		},
		{
			name:          "connect only",
			body:          `addresses: ["a:1"], timeouts: {connect: 1s}`,
			wantDialBound: time.Second + dialkit.DefaultReadBound,
		},
		{
			name:          "write only",
			body:          `addresses: ["a:1"], timeouts: {write: 1s}`,
			wantDialBound: dialkit.DefaultDialBound + dialkit.DefaultReadBound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plan := redisdial.New().Plan(redisConn(t, tt.body), &segmentstore.Env{})

			assert.Equal(t, tt.wantDialBound, plan.DialBound)
		})
	}
}

// Options carries the addresses, the credentials, TLS and the timeouts of the connection to go-redis.
func TestOptions(t *testing.T) {
	t.Parallel()

	secrets := bootstrap.LoadOptions{
		LookupEnv:          dialtest.SecretEnv,
		ReadFile:           dialtest.CABundles(t),
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	tests := []struct {
		wantPassword string
		body         string
		name         string
		wantAddrs    []string
		wantDial     time.Duration
		wantDB       int
		wantRetries  int
		wantPool     int
		wantRead     time.Duration
		wantWrite    time.Duration
		wantCluster  bool
		wantErr      bool
		wantTLS      bool
	}{
		{name: "plain", body: `addresses: ["a:1", "b:2"]`, wantAddrs: []string{addrA, "b:2"}},
		{
			name: "credentials and settings",
			body: `addresses: ["a:1"], username: u, password: {fromEnv: SEGPASS}, db: 2, maxRetries: -1, ` +
				`poolSize: 4, timeouts: {connect: 1s, read: 2s, write: 3s}`,
			wantAddrs: []string{addrA}, wantPassword: dialtest.Password(), wantDB: 2,
			wantRetries: -1, wantPool: 4, wantDial: time.Second, wantRead: 2 * time.Second, wantWrite: 3 * time.Second,
		},
		{
			name: "cluster", body: `addresses: ["a:1", "b:2"], cluster: true`,
			wantAddrs: []string{addrA, "b:2"}, wantCluster: true,
		},
		{
			name: "TLS", body: `addresses: ["a:1"], tls: {enable: true, serverName: x, caBundleFile: /ca.pem}`,
			wantAddrs: []string{addrA}, wantTLS: true,
		},
		{name: "TLS off", body: `addresses: ["a:1"], tls: {enable: false}`, wantAddrs: []string{addrA}},
		{name: "unset password", body: `addresses: ["a:1"], password: {fromEnv: MISSING}`, wantErr: true},
		{
			name: "unreadable CA bundle", body: `addresses: ["a:1"], tls: {enable: true, caBundleFile: /nowhere}`,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conn := redisConn(t, tt.body)

			opts, err := redisdial.Options(conn.Redis, secrets)
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, opts)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantAddrs, opts.Addrs)
			assert.Equal(t, tt.wantPassword, opts.Password)
			assert.Equal(t, tt.wantDB, opts.DB)
			assert.Equal(t, tt.wantCluster, opts.IsClusterMode)
			assert.Equal(t, tt.wantRetries, opts.MaxRetries)
			assert.Equal(t, tt.wantPool, opts.PoolSize)
			assert.Equal(t, tt.wantDial, opts.DialTimeout)
			assert.Equal(t, tt.wantRead, opts.ReadTimeout)
			assert.Equal(t, tt.wantWrite, opts.WriteTimeout)
			assert.True(t, opts.ContextTimeoutEnabled)
			assert.Equal(t, tt.wantTLS, opts.TLSConfig != nil)
		})
	}
}

// A dial that the context ends is an error of the class unavailable; Close of a handle that is closed already says so.
func TestDialer_Dial_Context(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	plan := redisdial.New().Plan(redisConn(t, `addresses: ["`+stub.Address()+`"]`), &segmentstore.Env{})

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	handle, err := plan.Dial(ctx)
	require.ErrorIs(t, err, redissegment.ErrUnavailable)
	assert.Nil(t, handle)

	handle, err = plan.Dial(t.Context())
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	require.Error(t, handle.Close(), "the client is closed already")
}

// A binding of no definition is a binding that serves nothing.
func TestHandle_Bind(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	plan := redisdial.New().Plan(redisConn(t, `addresses: ["`+stub.Address()+`"]`), &segmentstore.Env{})

	handle, err := plan.Dial(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, handle.Close()) })

	binding, err := handle.Bind(nil)
	require.NoError(t, err)
	assert.NotNil(t, binding.Provider)
}

// NewClient builds the client of a connection with no command sent: a single address is a client of one server, several
// are a cluster client, which the flag source scans master by master; a password that cannot be read is an error that
// names the setting.
func TestNewClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		opts        bootstrap.LoadOptions
		name        string
		body        string
		wantErr     string
		wantCluster bool
		// wantDeployment is what the client tells the segment provider: from the settings, with no look at its type
		wantDeployment redissegment.Deployment
	}{
		{name: "one address", body: `addresses: ["a:1"]`, wantDeployment: redissegment.DeploymentStandalone},
		{
			name: "several addresses", body: `addresses: ["a:1", "b:2"]`, wantCluster: true,
			wantDeployment: redissegment.DeploymentCluster,
		},
		{
			name: "a configuration endpoint", body: `addresses: ["a:1"], cluster: true`, wantCluster: true,
			wantDeployment: redissegment.DeploymentCluster,
		},
		{
			name: "sentinels", body: `sentinel: {masterName: m, addresses: ["s:1"]}`,
			wantDeployment: redissegment.DeploymentSentinel,
		},
		{
			name: "a password that is not set",
			body: `addresses: ["a:1"], password: {fromEnv: NOT_SET}`,
			opts: bootstrap.LoadOptions{
				LookupEnv:          func(string) (string, bool) { return "", false },
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
			wantErr: "password",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conn := redisConn(t, tt.body)

			opts := tt.opts
			if opts.LookupEnv == nil {
				opts = bootstrap.LoadOptions{
					LookupEnv:          dialtest.SecretEnv,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				}
			}

			providers, _ := dialtest.NewTracing(t)

			client, err := redisdial.NewClient(conn.Redis, opts, providers)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, client)

				return
			}

			require.NoError(t, err)
			require.NoError(t, client.Close())
			assert.Equal(t, tt.wantCluster, client.Cluster() != nil)

			var described redissegment.Options

			client.Describe(&described)
			assert.Equal(t, tt.wantDeployment, described.Deployment)
			assert.Equal(t, tt.wantCluster, described.Primaries != nil)
			require.NotNil(t, described.Sockets)
		})
	}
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
			body := `addresses: ["` + stub.Address() + `"], timeouts: {connect: ` + connectionTimeout.String() + `, read: ` +
				connectionTimeout.String() + `, write: ` + connectionTimeout.String() + `}` + tt.body
			plan := redisdial.New().Plan(redisConn(t, body), &segmentstore.Env{})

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

			require.ErrorIs(t, err, redissegment.ErrTimeout)
			assert.Less(t, elapsed, connectionTimeout/2, "the bound of the lookup ended the call, not the connection")
			assert.Equal(t, []segment.State{segment.Unknown}, []segment.State{lookups[0].State})
		})
	}
}

// A segment in snapshot mode is probed at start with its SSCAN: a user without that command is found by the check of
// Init, which names it. A lookup segment is never probed with it.
func TestHandle_BindChecksTheSnapshotPermissions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		mode        segment.Mode
		wantInitErr string
	}{
		{name: "snapshot: SSCAN denied fails the check", mode: segment.ModeSnapshot, wantInitErr: "SSCAN"},
		{name: "lookup: SSCAN is not needed", mode: segment.ModeLookup},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, map[string][]string{segKey: {"alice"}}, nil)
			stub.FailCommand("SSCAN", noPermReply)

			plan := redisdial.New().Plan(redisConn(t, `addresses: ["`+stub.Address()+`"]`), &segmentstore.Env{})

			handle, err := plan.Dial(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, handle.Close()) })

			binding, err := handle.Bind([]segmentruntime.BoundDefinition{
				{Name: "audience", Key: segKey, Layout: segment.LayoutSet, Mode: tt.mode},
			})
			require.NoError(t, err)

			initErr := binding.Provider.Capabilities().Initializer.Init(t.Context())
			if tt.wantInitErr != "" {
				require.ErrorIs(t, initErr, redissegment.ErrInit)
				assert.Contains(t, initErr.Error(), tt.wantInitErr)

				return
			}

			require.NoError(t, initErr)
		})
	}
}
