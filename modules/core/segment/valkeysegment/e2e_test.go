//go:build docker

package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testcontainerredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	valkeyImage = "docker.io/valkey/valkey:9-alpine"
	redisImage  = "docker.io/redis:8-alpine"

	clusterNodes    = 3
	clusterBasePort = 7000
	e2eTimeout      = 5 * time.Second
)

const (
	loadIDSpace = 400 // ids m0..m399, the even ones are members
	loadTotal   = 12000
	// loadSlowdown is how many times the slowest call of the steady runs of the same test (no fault, same machine, same
	// load) a call under a fault may take beyond its timeout: the bound follows the speed of the runner, not a clock.
	loadSlowdown  = 10
	loadSteadyTTL = 5 * time.Second
	loadSlowTTL   = 100 * time.Millisecond
	loadPauseMS   = "300"
	loadRecovery  = 200
)

const (
	seedChunk    = 10_000
	userLookup   = "lookup"
	userSnapshot = "snapshot"
)

// e2eServer is a real store and the options of a client of it that counts the writes of its connections.
type e2eServer struct {
	container *testcontainerredis.RedisContainer
	writes    *atomic.Int64
	address   string
}

// writeGate holds the writes of the connections of a client while it is armed: the command of a call stays in the
// client until the test opens the gate or the connection closes. It is a gate that the test controls, not a delay.
type writeGate struct {
	open    chan struct{}
	entered chan struct{}
	mu      sync.Mutex
}

type gatedConn struct {
	net.Conn

	gate   *writeGate
	closed chan struct{}
	once   sync.Once
}

// loadProvider builds a provider of one type and mode over a store.
type loadProvider struct {
	build func(tb testing.TB, srv *e2eServer, timeout time.Duration) (segment.Provider, func())
	name  string
}

// loadStats is what a run of the load saw.
type loadStats struct {
	classes map[string]int
	latency []time.Duration
	elapsed time.Duration
	wrong   int64
	unknown int64
	failed  int64
	maxCall time.Duration
	allocs  uint64
	calls   int64
	lookups int64
}

// snapEnv is a real store with a provider whose keys are private to one case.
type snapEnv struct {
	prov   *valkeysegment.Provider
	writer valkey.Client
	prefix string
	bumps  int
}

func startServerImage(tb testing.TB, image string) *e2eServer {
	tb.Helper()

	ctx := context.Background()

	container, err := testcontainerredis.Run(ctx, image)
	testcontainers.CleanupContainer(tb, container)
	require.NoError(tb, err)

	address, err := container.Endpoint(ctx, "")
	require.NoError(tb, err)

	return &e2eServer{container: container, address: address, writes: &atomic.Int64{}}
}

func (s *e2eServer) option(dial func(context.Context, string, *net.Dialer) (net.Conn, error)) *valkey.ClientOption {
	return &valkey.ClientOption{
		InitAddress:       []string{s.address},
		DisableCache:      true,
		DisableRetry:      true,
		PipelineMultiplex: -1, // one connection: the setup writes of a multiplex would count as calls
		DialCtxFn: func(ctx context.Context, addr string, dialer *net.Dialer, _ *tls.Config) (net.Conn, error) {
			conn, err := dial(ctx, addr, dialer)
			if err != nil {
				return nil, err
			}

			return &countingConn{Conn: conn, writes: s.writes}, nil
		},
	}
}

// defaultOption is the client option with the connection settings of valkey-go left at their defaults: no single
// connection and no counting dialer. The load test and the benchmark use it.
func (s *e2eServer) defaultOption() *valkey.ClientOption {
	return &valkey.ClientOption{InitAddress: []string{s.address}}
}

func plainDial(ctx context.Context, addr string, dialer *net.Dialer) (net.Conn, error) {
	got, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return got, fmt.Errorf("dial context: %w", err)
	}

	return got, nil
}

// seed returns a client for loading the data of a test, closed at the end of it.
//
//nolint:ireturn // implements valkey.Client, which valkey.NewClient returns
func seed(tb testing.TB, opt *valkey.ClientOption) valkey.Client {
	tb.Helper()

	plain := *opt
	plain.DialCtxFn = nil

	client, err := valkey.NewClient(plain)
	require.NoError(tb, err)
	tb.Cleanup(client.Close)

	return client
}

func load(tb testing.TB, client valkey.Client, set string, ids ...string) {
	tb.Helper()

	require.NoError(tb, client.Do(context.Background(), client.B().Sadd().Key(set).Member(ids...).Build()).Error())
}

func loadKey(tb testing.TB, client valkey.Client, key string) {
	tb.Helper()

	require.NoError(tb, client.Do(context.Background(), client.B().Set().Key(key).Value("1").Build()).Error())
}

// calls returns the calls that the server counted for the command, from INFO commandstats.
func calls(tb testing.TB, client valkey.Client, command string) int {
	tb.Helper()

	info, err := client.Do(context.Background(), client.B().Info().Section("commandstats").Build()).ToString()
	require.NoError(tb, err)

	for line := range strings.SplitSeq(info, "\r\n") {
		if rest, found := strings.CutPrefix(line, "cmdstat_"+command+":calls="); found {
			count, _, _ := strings.Cut(rest, ",")
			val, convErr := strconv.Atoi(count)
			require.NoError(tb, convErr)

			return val
		}
	}

	return 0
}

func e2eProvider(tb testing.TB, opt *valkey.ClientOption, opts *valkeysegment.Options) *valkeysegment.Provider {
	tb.Helper()

	if opts == nil {
		opts = &valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			Timeout:          0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		}
	}

	if opts.Segments == nil {
		opts.Segments = map[string]valkeysegment.SegmentOptions{
			segBeta: {Key: keyBeta}, segFlags: {Layout: valkeysegment.LayoutKeys, Key: flagPrefix},
		}
	}

	prov, err := valkeysegment.Dial(opt, opts)
	require.NoError(tb, err)
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		assert.NoError(tb, prov.Shutdown(ctx))
	})

	return prov
}

// TestE2EContains runs on Valkey and on Redis: the store is whatever answers SMISMEMBER and EXISTS.
func TestE2EContains(t *testing.T) {
	t.Parallel()

	for _, image := range []string{valkeyImage, redisImage} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, image)
			opt := srv.option(plainDial)
			client := seed(t, opt)

			load(t, client, keyBeta, idAlice, idCarol)
			loadKey(t, client, flagPrefix+idAlice)

			tests := []struct {
				name       string
				opts       *valkeysegment.Options
				lookups    []segment.Lookup
				wantStates []segment.State
			}{
				{
					name:       "member and not member",
					lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
					wantStates: []segment.State{segment.Member, segment.NotMember},
				},
				{
					name:    "missing key is unknown",
					lookups: []segment.Lookup{lk(segGhost, idAlice)},
					opts: &valkeysegment.Options{MissingKey: valkeysegment.MissingUnknown,
						Segments: map[string]valkeysegment.SegmentOptions{segGhost: {}},
						Observer: nil,
						Atomic:   nil,
						Logger:   nil,
						Tracing: tracing.Providers{
							TracerProvider: nil,
							MeterProvider:  nil,
							Propagator:     nil,
						},
						Now:              nil,
						Reconnects:       nil,
						KeyPrefix:        "",
						Pipelining:       "",
						MaxIDBytes:       0,
						Timeout:          0,
						BlockingPipeline: 0,
						ConnWriteTimeout: 0,
						ConnectTimeout:   0,
						Retry:            false,
					},
					wantStates: []segment.State{segment.Unknown},
				},
				{
					name:    "missing key is not member on request",
					lookups: []segment.Lookup{lk(segGhost, idAlice)},
					opts: &valkeysegment.Options{
						MissingKey: valkeysegment.MissingNotMember,
						Segments:   map[string]valkeysegment.SegmentOptions{segGhost: {}},
						Observer:   nil,
						Atomic:     nil,
						Logger:     nil,
						Tracing: tracing.Providers{
							TracerProvider: nil,
							MeterProvider:  nil,
							Propagator:     nil,
						},
						Now:              nil,
						Reconnects:       nil,
						KeyPrefix:        "",
						Pipelining:       "",
						MaxIDBytes:       0,
						Timeout:          0,
						BlockingPipeline: 0,
						ConnWriteTimeout: 0,
						ConnectTimeout:   0,
						Retry:            false,
					},
					wantStates: []segment.State{segment.NotMember},
				},
				{
					name:       nameKeysLayout,
					lookups:    []segment.Lookup{lk(segFlags, idAlice), lk(segFlags, "zed")},
					wantStates: []segment.State{segment.Member, segment.NotMember},
				},
				{
					name:       "set and keys in one call",
					lookups:    []segment.Lookup{lk(segFlags, idAlice), lk(segBeta, idCarol), lk(segBeta, "x")},
					wantStates: []segment.State{segment.Member, segment.Member, segment.NotMember},
				},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()

					prov := e2eProvider(t, opt, tt.opts)

					require.NoError(t, prov.Init(context.Background()))
					require.NoError(t, prov.Contains(context.Background(), tt.lookups))
					assert.Equal(t, tt.wantStates, states(tt.lookups))
				})
			}
		})
	}
}

func TestE2EOneRoundTrip(t *testing.T) {
	t.Parallel()

	srv := startServerImage(t, valkeyImage)
	opt := srv.option(plainDial)
	client := seed(t, opt)

	load(t, client, keyBeta, "id3")

	lookups := make([]segment.Lookup, 8)
	for i := range lookups {
		lookups[i] = lk(segBeta, "id"+strconv.Itoa(i))
	}

	prov := e2eProvider(
		t,
		opt,
		&valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown,
			Timeout:    e2eTimeout,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)

	// the first use of a connection writes its setup: warm it before counting
	require.NoError(t, prov.Init(context.Background()))

	beforeWrites := srv.writes.Load()
	beforeSMIs := calls(t, client, "smismember")
	beforeExists := calls(t, client, "exists")

	require.NoError(t, prov.Contains(context.Background(), lookups))

	assert.Equal(t, int64(1), srv.writes.Load()-beforeWrites, "one write of the client for the whole call")
	assert.Equal(t, 1, calls(t, client, "smismember")-beforeSMIs, "one SMISMEMBER for the eight ids")
	assert.Equal(t, 1, calls(t, client, "exists")-beforeExists, "one key check")

	want := make([]segment.State, len(lookups))
	for i := range want {
		want[i] = segment.NotMember
	}

	want[3] = segment.Member

	assert.Equal(t, want, states(lookups))
}

func TestE2EServerStopped(t *testing.T) {
	t.Parallel()

	srv := startServerImage(t, valkeyImage)
	opt := srv.option(plainDial)
	load(t, seed(t, opt), keyBeta, idAlice)

	prov := e2eProvider(
		t,
		opt,
		&valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown,
			Timeout:    2 * time.Second,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	before := []segment.Lookup{lk(segBeta, idAlice)}

	require.NoError(t, prov.Contains(context.Background(), before))
	require.Equal(t, []segment.State{segment.Member}, states(before))
	require.NoError(t, srv.container.Stop(context.Background(), nil))

	lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")}
	err := prov.Contains(context.Background(), lookups)

	var lookupErr *valkeysegment.LookupError

	require.ErrorAs(t, err, &lookupErr)
	assert.Contains(
		t,
		[]valkeysegment.Class{valkeysegment.ClassUnavailable, valkeysegment.ClassTimeout},
		lookupErr.Class,
	)
	assert.Equal(t, 2, lookupErr.Failed)
	assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, states(lookups))
}

// startCluster starts one container that runs three Valkey masters on fixed internal ports and joins them in one
// cluster. The nodes announce their internal addresses, so the client dials the mapped port of the internal port
// that it is told.
func startCluster(t *testing.T) *valkey.ClientOption {
	t.Helper()

	ctx := context.Background()
	ports := make([]string, clusterNodes)
	exposed := make([]string, clusterNodes)
	script := new(strings.Builder)

	for i := range clusterNodes {
		ports[i] = strconv.Itoa(clusterBasePort + i)
		exposed[i] = ports[i] + "/tcp"

		_, _ = script.WriteString(
			"valkey-server --port " + ports[i] + " --cluster-enabled yes --cluster-config-file /tmp/nodes-" +
				ports[i] + ".conf --cluster-node-timeout 5000 --appendonly no --save '' & ",
		)
	}

	_, _ = script.WriteString("wait")

	node, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        valkeyImage,
		Entrypoint:   []string{"sh", "-c"},
		Cmd:          []string{script.String()},
		ExposedPorts: exposed,
		WaitingFor:   wait.ForLog("Ready to accept connections").WithOccurrence(clusterNodes),
		Started:      true,
	})
	testcontainers.CleanupContainer(t, node)
	require.NoError(t, err)

	host, err := node.Host(ctx)
	require.NoError(t, err)

	mapped := map[string]string{} // the internal port to the address that the host reaches it on

	for _, port := range ports {
		hostPort, portErr := node.MappedPort(ctx, port+"/tcp")
		require.NoError(t, portErr)

		mapped[port] = net.JoinHostPort(host, hostPort.Port())
	}

	members := make([]string, clusterNodes)
	for i, port := range ports {
		members[i] = "127.0.0.1:" + port
	}

	create := append([]string{"valkey-cli", "-p", ports[0], "--cluster", "create"}, members...)
	code, out, err := node.Exec(ctx, append(create, "--cluster-yes"))
	require.NoError(t, err)

	body := new(strings.Builder)

	if out != nil {
		buf := make([]byte, 4096)
		n, err2 := out.Read(buf)
		require.NoError(t, err2)

		_, _ = body.Write(buf[:n])
	}

	require.Zero(t, code, body.String())

	// the nodes agree that the cluster is up before the first command: any node answers CLUSTERDOWN until then
	segmenttest.AwaitClusterReady(t, ports, func(cmd []string) (string, error) {
		_, reply, execErr := node.Exec(ctx, cmd)
		if execErr != nil {
			return "", fmt.Errorf("cluster info: %w", execErr)
		}

		buf, readErr := io.ReadAll(reply)
		if readErr != nil {
			return "", fmt.Errorf("cluster info: %w", readErr)
		}

		return string(buf), nil
	})

	return &valkey.ClientOption{
		InitAddress:  []string{mapped[ports[0]]},
		DisableCache: true,
		DisableRetry: true,
		DialCtxFn: func(dialCtx context.Context, addr string, dialer *net.Dialer, _ *tls.Config) (net.Conn, error) {
			_, port, splitErr := net.SplitHostPort(addr)
			if splitErr != nil {
				return nil, fmt.Errorf("cluster address %q: %w", addr, splitErr)
			}

			target, known := mapped[port]
			if !known {
				target = addr
			}

			return plainDial(dialCtx, target, dialer)
		},
	}
}

// A call with set segments and keys segments is one write of the client, one MULTI and one EXEC on the real store,
// for either missing key policy.
func TestE2EMixedLayoutsAreOneTransaction(t *testing.T) {
	t.Parallel()

	for _, missing := range []valkeysegment.MissingKey{valkeysegment.MissingNotMember, valkeysegment.MissingUnknown} {
		t.Run(string(missing), func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, valkeyImage)
			opt := srv.option(plainDial)
			client := seed(t, opt)

			load(t, client, keyBeta, idAlice)
			load(t, client, "seg:{two}", idCarol)
			loadKey(t, client, flagPrefix+idAlice)

			prov := e2eProvider(t, opt, &valkeysegment.Options{
				MissingKey: missing, Timeout: e2eTimeout,
				Segments: map[string]valkeysegment.SegmentOptions{
					segBeta: {Key: keyBeta}, "two": {Key: "seg:{two}"},
					segFlags: {Layout: valkeysegment.LayoutKeys, Key: flagPrefix},
				},
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})

			require.NoError(t, prov.Init(context.Background()))

			writes, multis, execs := srv.writes.Load(), calls(t, client, "multi"), calls(t, client, "exec")
			lookups := []segment.Lookup{
				lk(
					segBeta,
					idAlice,
				),
				lk("two", idAlice),
				lk(segFlags, idAlice),
				lk(segFlags, "zed"),
				lk(segBeta, "zed"),
			}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, []segment.State{
				segment.Member, segment.NotMember, segment.Member, segment.NotMember, segment.NotMember,
			}, states(lookups))
			assert.Equal(t, int64(1), srv.writes.Load()-writes, "one write of the client")
			assert.Equal(t, 1, calls(t, client, "multi")-multis, "one MULTI")
			assert.Equal(t, 1, calls(t, client, "exec")-execs, "one EXEC")
		})
	}
}

func TestE2ECluster(t *testing.T) {
	t.Parallel()

	opt := startCluster(t)
	names := []string{"alpha", segBeta, "gamma"}
	segs := map[string]valkeysegment.SegmentOptions{segFlags: {Layout: valkeysegment.LayoutKeys, Key: flagPrefix}}

	var client valkey.Client

	// the cluster accepts clients once every node agrees that it is up
	require.Eventually(t, func() bool {
		var err error

		client, err = valkey.NewClient(*opt)

		return err == nil
	}, 60*time.Second, 200*time.Millisecond)
	t.Cleanup(client.Close)

	require.Eventually(t, func() bool {
		return client.Do(context.Background(), client.B().Set().Key("cluster:probe").Value("1").Build()).Error() == nil
	}, 60*time.Second, 200*time.Millisecond)

	for _, name := range names {
		segs[name] = valkeysegment.SegmentOptions{} // the default key has the hash tag
		load(t, client, "semaphore:segment:{"+name+"}", idAlice, name+"-only")
	}

	loadKey(t, client, flagPrefix+idAlice)
	loadKey(t, client, flagPrefix+"bob")

	prov := e2eProvider(
		t,
		opt,
		&valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown,
			Segments:   segs,
			Timeout:    e2eTimeout,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)

	require.NoError(t, prov.Init(context.Background()))

	lookups := []segment.Lookup{
		lk("alpha", idAlice), lk(segBeta, "zed"), lk("gamma", "gamma-only"),
		lk(segFlags, "bob"), lk(segFlags, "zed"), lk(segBeta, idAlice),
	}

	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, []segment.State{
		segment.Member, segment.NotMember, segment.Member, segment.Member, segment.NotMember, segment.Member,
	}, states(lookups))

	got, err := prov.Exists(context.Background(), []string{"alpha", segBeta, "gamma", segFlags, segNope})
	require.NoError(t, err)
	assert.Equal(t, []segment.State{
		segment.Member, segment.Member, segment.Member, segment.Unknown, segment.Unknown,
	}, got)
}

// arm makes the next writes wait, and returns the channel that tells that one is waiting.
func (g *writeGate) arm() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.open, g.entered = make(chan struct{}), make(chan struct{}, 64)

	return g.entered
}

func (g *writeGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.open != nil {
		close(g.open)

		g.open = nil
	}
}

func (g *writeGate) state() (chan struct{}, chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.open, g.entered
}

func (c *gatedConn) Write(buf []byte) (int, error) {
	open, entered := c.gate.state()
	if open != nil {
		entered <- struct{}{}

		select {
		case <-open:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}

	got, err := c.Conn.Write(buf)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (c *gatedConn) Close() error {
	c.once.Do(func() { close(c.closed) })

	err := c.Conn.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

// TestE2ECallEndings is the table of TestCallEndings against a real store: the command of the call is held in the
// client by a gate, and the test ends the call.
func TestE2ECallEndings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call         func(t *testing.T, prov *valkeysegment.Provider, gate *writeGate) error
		name         string
		wantHealth   string
		timeout      time.Duration
		wantClass    valkeysegment.Class
		wantDeadline bool
		wantTimeouts uint64
		wantCanceled uint64
	}{
		{
			name: "the deadline of the call passed", timeout: time.Nanosecond,
			call: func(t *testing.T, prov *valkeysegment.Provider, _ *writeGate) error {
				t.Helper()

				return prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the caller cancelled before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, _ *writeGate) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the caller cancelled during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, gate *writeGate) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())

				return gatedCall(ctx, t, prov, gate, cancel)
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller passed during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, gate *writeGate) error {
				t.Helper()

				ctx, expire := newExpiring()

				return gatedCall(ctx, t, prov, gate, expire)
			},
			wantClass: valkeysegment.ClassCanceled, wantDeadline: true, wantCanceled: 1,
		},
		{
			name: "the provider was shut down during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, gate *writeGate) error {
				t.Helper()

				return gatedCall(context.Background(), t, prov, gate, func() {
					expired, cancel := context.WithCancel(context.Background())
					cancel()

					require.ErrorIs(t, prov.Shutdown(expired), context.Canceled)
				})
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, valkeyImage)
			gate := &writeGate{}
			opt := srv.option(func(ctx context.Context, addr string, dialer *net.Dialer) (net.Conn, error) {
				conn, err := plainDial(ctx, addr, dialer)
				if err != nil {
					return nil, err
				}

				return &gatedConn{Conn: conn, gate: gate, closed: make(chan struct{})}, nil
			})
			load(t, seed(t, opt), keyBeta, idAlice)

			counters := &valkeysegment.Counters{}
			prov := e2eProvider(t, opt, &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown, Observer: counters, Timeout: tt.timeout,
				Pipelining: valkeysegment.PipeliningAlways,
				Segments:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})

			t.Cleanup(gate.release) // runs before the Shutdown of the provider

			err := tt.call(t, prov, gate)

			var lookupErr *valkeysegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(
				t,
				tt.wantClass == valkeysegment.ClassCanceled && !tt.wantDeadline,
				errors.Is(err, context.Canceled),
			)
			assert.Equal(t, tt.wantClass == valkeysegment.ClassTimeout || tt.wantDeadline,
				errors.Is(err, context.DeadlineExceeded))
			assert.Equal(t, tt.wantHealth, prov.Health().Failure)

			stats := counters.Snapshot()

			assert.Equal(t, tt.wantTimeouts, stats.Failures[healthTimeout])
			assert.Equal(t, tt.wantCanceled, stats.Canceled)
			assert.Len(t, stats.Failures, int(min(tt.wantTimeouts, math.MaxInt64)), "no other class moved")
		})
	}
}

// gatedCall runs a call whose command the gate holds, runs after once the gate has it, and returns the error.
func gatedCall(
	ctx context.Context, t *testing.T, prov *valkeysegment.Provider, gate *writeGate, after func(),
) error {
	t.Helper()

	entered := gate.arm()
	errs := make(chan error, 1)

	go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	select {
	case <-entered:
	case err := <-errs:
		require.Fail(t, "the call ended before the gate held it", "%v", err)
	case <-time.After(time.Minute):
		require.Fail(t, "the call did not reach the gate")
	}

	after()

	return <-errs
}

// TestE2EAtomicExistence runs the atomic check and the plain pair on Valkey and on Redis and counts the commands that
// the server served for one lookup call.
func TestE2EAtomicExistence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		image      string
		wantStates []segment.State
		wantMulti  int
		disable    bool
	}{
		{
			name: "valkey atomic", image: valkeyImage, wantMulti: 1,
			wantStates: []segment.State{segment.Member, segment.NotMember, segment.Unknown},
		},
		{
			name: "valkey off", image: valkeyImage, disable: true,
			wantStates: []segment.State{segment.Member, segment.NotMember, segment.Unknown},
		},
		{
			name: "redis atomic", image: redisImage, wantMulti: 1,
			wantStates: []segment.State{segment.Member, segment.NotMember, segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, tt.image)
			opt := srv.option(plainDial)
			client := seed(t, opt)

			load(t, client, keyBeta, "id1")

			prov := e2eProvider(t, opt, &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown,
				Timeout:    e2eTimeout,
				Atomic:     new(!tt.disable),
				Segments: map[string]valkeysegment.SegmentOptions{
					segBeta:  {Key: keyBeta},
					segGhost: {Key: keyGhost},
				},
				Observer: nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})
			require.NoError(t, prov.Init(context.Background()))

			before := map[string]int{}
			for _, name := range []string{"multi", "exec", "exists", "smismember"} {
				before[name] = calls(t, client, name)
			}

			lookups := []segment.Lookup{lk(segBeta, "id1"), lk(segBeta, "zed"), lk(segGhost, "id1")}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, tt.wantStates, states(lookups))
			assert.Equal(t, tt.wantMulti, calls(t, client, "multi")-before["multi"], "one MULTI for the whole call")
			assert.Equal(t, tt.wantMulti, calls(t, client, "exec")-before["exec"], "EXEC")
			assert.Equal(t, 2, calls(t, client, "exists")-before["exists"], "one EXISTS for each set")
			assert.Equal(t, 2, calls(t, client, "smismember")-before["smismember"], "one SMISMEMBER for each set")
		})
	}
}

// loadSize is the batch size of a call: 1, 10 or 100 ids.
func loadSize(n int) int { return []int{1, 10, 100}[n%3] }

func loadProviders() []loadProvider {
	valkeyMode := func(mode valkeysegment.Pipelining) loadProvider {
		return loadProvider{
			name: "valkey/" + string(mode),
			build: func(tb testing.TB, srv *e2eServer, timeout time.Duration) (segment.Provider, func()) {
				tb.Helper()

				prov, err := valkeysegment.Dial(
					srv.defaultOption(),
					&valkeysegment.Options{MissingKey: valkeysegment.MissingUnknown,
						Timeout: timeout, Pipelining: mode, Segments: loadSegments(),
						Observer: nil,
						Atomic:   nil,
						Logger:   nil,
						Tracing: tracing.Providers{
							TracerProvider: nil,
							MeterProvider:  nil,
							Propagator:     nil,
						},
						Now:              nil,
						Reconnects:       nil,
						KeyPrefix:        "",
						MaxIDBytes:       0,
						BlockingPipeline: 0,
						ConnWriteTimeout: 0,
						ConnectTimeout:   0,
						Retry:            false,
					},
				)
				require.NoError(tb, err)

				return prov, func() { shutdownProvider(tb, prov) }
			},
		}
	}

	return []loadProvider{
		{
			name: "redis",
			build: func(tb testing.TB, srv *e2eServer, timeout time.Duration) (segment.Provider, func()) {
				tb.Helper()

				prov, err := redissegment.Dial(
					&redis.UniversalOptions{Addrs: []string{srv.address}},
					&redissegment.Options{
						Deployment: redissegment.DeploymentStandalone,
						Timeout:    timeout,
						Segments: map[string]redissegment.SegmentOptions{
							segBeta: {Key: keyBeta}, segFlags: {Layout: redissegment.LayoutKeys, Key: flagPrefix},
						},
						Primaries:  nil,
						Sockets:    nil,
						Observer:   nil,
						Atomic:     nil,
						KeyPrefix:  "",
						MissingKey: "",
						MaxIDBytes: 0,
						Script:     false,
					},
				)
				require.NoError(tb, err)

				return prov, func() { shutdownProvider(tb, prov) }
			},
		},
		valkeyMode(valkeysegment.PipeliningAlways),
		valkeyMode(valkeysegment.PipeliningAuto),
	}
}

func loadSegments() map[string]valkeysegment.SegmentOptions {
	return map[string]valkeysegment.SegmentOptions{
		segBeta: {Key: keyBeta}, segFlags: {Layout: valkeysegment.LayoutKeys, Key: flagPrefix},
	}
}

func shutdownProvider(tb testing.TB, prov segment.Provider) {
	tb.Helper()

	stopper := prov.Capabilities().Shutdowner
	require.NotNil(tb, stopper)

	ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
	defer cancel()

	assert.NoError(tb, stopper.Shutdown(ctx))
}

func idOf(n int) string { return "m" + strconv.Itoa(n) }

// seedLoad loads the members m0, m2, ... of both layouts.
func seedLoad(tb testing.TB, client valkey.Client) {
	tb.Helper()

	members := make([]string, 0, loadIDSpace/2)
	sets := make([]valkey.Completed, 0, loadIDSpace/2)
	builder := client.B()

	for n := 0; n < loadIDSpace; n += 2 {
		members = append(members, idOf(n))
		sets = append(sets, builder.Set().Key(flagPrefix+idOf(n)).Value("1").Build())
	}

	load(tb, client, keyBeta, members...)

	for _, res := range client.DoMulti(context.Background(), sets...) {
		require.NoError(tb, res.Error())
	}
}

func classOf(err error) string {
	if vErr, ok := errors.AsType[*valkeysegment.LookupError](err); ok {
		return vErr.Class.String()
	}

	if rErr, ok := errors.AsType[*redissegment.LookupError](err); ok {
		return rErr.Class.String()
	}

	return "other"
}

// loadCalls is the lookups of one call of the load: the ids spread over the id space, in both layouts in turn.
func loadCalls(gor, i, size int) ([]segment.Lookup, []int) {
	calls := make([]segment.Lookup, size)
	ids := make([]int, size)

	for pos := range calls {
		ids[pos] = (gor*131 + i*17 + pos*7) % loadIDSpace

		name := segBeta
		if pos%2 == 1 {
			name = segFlags
		}

		calls[pos] = lk(name, idOf(ids[pos]))
	}

	return calls, ids
}

// runLoad makes total calls over the goroutines, with mixed batch sizes and both layouts, and checks every answer
// against the seeded membership. atMid runs once, on the goroutine that makes the call after a third of them.
func runLoad(tb testing.TB, prov segment.Provider, goroutines, total int, atMid func()) *loadStats {
	tb.Helper()

	var (
		wrong, unknown, failed, done, lookups atomic.Int64
		midOnce                               sync.Once
		wg                                    sync.WaitGroup
		mu                                    sync.Mutex
	)

	stats := &loadStats{classes: map[string]int{}}
	perG, extra := total/goroutines, total%goroutines // the remainder goes to the first workers: exactly total calls
	before, after := runtime.MemStats{}, runtime.MemStats{}

	runtime.ReadMemStats(&before)

	started := time.Now()

	for gor := range goroutines {
		wg.Go(func() {
			count := perG
			if gor < extra {
				count++
			}

			own := make([]time.Duration, 0, count)

			for i := range count {
				if atMid != nil && done.Load() >= int64(total/3) {
					midOnce.Do(atMid)
				}

				size := loadSize(gor + i)
				calls, ids := loadCalls(gor, i, size)

				begin := time.Now()
				err := prov.Contains(context.Background(), calls)
				took := time.Since(begin)

				own = append(own, took)

				done.Add(1)
				lookups.Add(int64(size))

				bad, missing := checkAnswers(calls, ids)

				wrong.Add(bad)
				unknown.Add(missing)

				if err != nil {
					failed.Add(1)

					mu.Lock()
					stats.classes[classOf(err)]++
					mu.Unlock()
				}
			}

			mu.Lock()

			stats.latency = append(stats.latency, own...)

			mu.Unlock()
		})
	}

	wg.Wait()

	stats.elapsed = time.Since(started)

	runtime.ReadMemStats(&after)

	stats.allocs = after.Mallocs - before.Mallocs
	stats.calls = done.Load()
	stats.lookups = lookups.Load()
	stats.wrong, stats.unknown, stats.failed = wrong.Load(), unknown.Load(), failed.Load()
	slices.Sort(stats.latency)

	if n := len(stats.latency); n > 0 {
		stats.maxCall = stats.latency[n-1]
	}

	return stats
}

// checkAnswers counts the answers that are wrong (a member reported as not a member, or the reverse) and the ones
// that are unknown, against the seeded membership: the even ids are members.
func checkAnswers(calls []segment.Lookup, ids []int) (int64, int64) {
	var wrong, unknown int64

	for pos := range calls {
		want := segment.NotMember
		if ids[pos]%2 == 0 {
			want = segment.Member
		}

		if calls[pos].State == segment.Unknown {
			unknown++
		} else if calls[pos].State != want {
			wrong++
		}
	}

	return wrong, unknown
}

func (s *loadStats) percentile(p float64) time.Duration {
	if len(s.latency) == 0 {
		return 0
	}

	return s.latency[int(float64(len(s.latency)-1)*p)]
}

func (s *loadStats) report(tb testing.TB, label string) {
	tb.Helper()

	tb.Logf("%s: %d calls, %.0f calls/s, p50 %v, p99 %v, max %v, %.0f allocs/call, unknown %d, failed %d %v",
		label, s.calls, float64(s.calls)/s.elapsed.Seconds(), s.percentile(0.50), s.percentile(0.99), s.maxCall,
		float64(s.allocs)/float64(s.calls), s.unknown, s.failed, s.classes)
}

// requireRecovered checks that the same provider answers everything correctly again.
func requireRecovered(t *testing.T, prov segment.Provider) {
	t.Helper()

	// the first calls after a fault may still meet the dead connection
	require.Eventually(t, func() bool {
		calls := []segment.Lookup{lk(segBeta, idOf(2))}

		return prov.Contains(context.Background(), calls) == nil && calls[0].State == segment.Member
	}, 30*time.Second, 50*time.Millisecond, "the provider does not recover")

	stats := runLoad(t, prov, 1, loadRecovery, nil)

	assert.Zero(t, stats.wrong, "wrong answers after the recovery")
	assert.Zero(t, stats.failed, "failed calls after the recovery")
	assert.Zero(t, stats.unknown, "unknown answers after the recovery")
}

// goroutinesBack waits, without starting a goroutine of its own, until the goroutine count is back to the baseline.
func goroutinesBack(t *testing.T, baseline int) {
	t.Helper()

	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()

	// E2e test checks the goroutine count every 100ms until a deadline.
	ticks, stopTicks := poller.NewTicker(100 * time.Millisecond)
	defer stopTicks()

	for runtime.NumGoroutine() > baseline {
		select {
		case <-ticks:
		case <-deadline.C:
			const goroutineDumpMode = 2

			left := runtime.NumGoroutine()

			var stacks strings.Builder

			if prof := pprof.Lookup("goroutine"); prof != nil {
				err := prof.WriteTo(&stacks, goroutineDumpMode)
				if err != nil {
					_, _ = stacks.WriteString(err.Error())
				}
			}

			assert.LessOrEqual(
				t,
				left,
				baseline,
				"goroutines left after the run:\n%s",
				stacks.String(),
			)

			return
		}
	}
}

// The load tests are not parallel: they measure a whole process, and they count its goroutines.
//
//nolint:paralleltest // the throughput and the goroutine count are process wide
func TestE2ELoad(t *testing.T) {
	srv := startServerImage(t, valkeyImage)
	adminOpt := srv.option(plainDial)
	// Keep admin's goroutine count constant across subtests: start its background pipeline before any subtest
	// samples baseline, and disable idle keepalive pings so backgroundPing cannot race with fault injection
	// (promoting a sync pipe to background mode mid-subtest) or add transient goroutines during sampling.
	adminOpt.AlwaysPipelining = true
	adminOpt.Dialer.KeepAlive = -1
	admin := seed(t, adminOpt)

	seedLoad(t, admin)

	allowed := []string{valkeysegment.ClassUnavailable.String(), valkeysegment.ClassTimeout.String()}
	faults := []struct {
		inject       func()
		name         string
		timeout      time.Duration
		bound        time.Duration // the longest that a call may take beyond the slowdown of the runner, see loadSlowdown
		wantTimeouts bool          // the fault must make deadlines fire
	}{
		{
			name:    "client kill of every connection",
			timeout: loadSteadyTTL,
			bound:   loadSteadyTTL,
			inject: func() {
				res := admin.Do(
					context.Background(),
					admin.B().Arbitrary("CLIENT").Args("KILL", "TYPE", "normal").Build(),
				)
				assert.NoError(t, res.Error())
			},
		},
		{
			name:         "slow server so that deadlines fire",
			timeout:      loadSlowTTL,
			bound:        loadSlowTTL,
			wantTimeouts: true,
			inject: func() {
				res := admin.Do(
					context.Background(),
					admin.B().Arbitrary("CLIENT").Args("PAUSE", loadPauseMS, "ALL").Build(),
				)
				assert.NoError(t, res.Error())
			},
		},
	}

	for _, each := range loadProviders() {
		t.Run(each.name, func(t *testing.T) {
			var steadyMax time.Duration

			for _, goroutines := range []int{64, 256} {
				baseline := runtime.NumGoroutine()
				prov, stop := each.build(t, srv, loadSteadyTTL)

				t.Cleanup(stop) // runs even when an assertion ends the subtest early
				stats := runLoad(t, prov, goroutines, loadTotal, nil)

				stats.report(t, each.name+" steady "+strconv.Itoa(goroutines)+" goroutines")
				assert.Zero(t, stats.wrong, "wrong answers")
				assert.Zero(t, stats.unknown, "unknown answers without a fault")
				assert.Zero(t, stats.failed, "failed calls without a fault: %v", stats.classes)
				assert.Equal(t, int64(loadTotal), stats.calls, "calls made")
				assert.Zero(t, stats.classes[valkeysegment.ClassTimeout.String()], "a call went past its deadline")

				steadyMax = max(steadyMax, stats.maxCall)

				stop()
				goroutinesBack(t, baseline)
			}

			for _, fault := range faults {
				t.Run(fault.name, func(t *testing.T) {
					baseline := runtime.NumGoroutine()
					prov, stop := each.build(t, srv, fault.timeout)

					t.Cleanup(stop)
					stats := runLoad(t, prov, 64, loadTotal, fault.inject)

					stats.report(t, each.name+" "+fault.name)
					assert.Zero(t, stats.wrong, "wrong answers under a fault")
					assert.Equal(t, int64(loadTotal), stats.calls, "calls made")
					assert.Less(t, stats.maxCall, fault.bound+loadSlowdown*steadyMax,
						"a call went past its deadline by more than the slowdown of this runner")

					if fault.wantTimeouts {
						assert.Positive(t, stats.classes[valkeysegment.ClassTimeout.String()], "no deadline fired")
					}

					for class := range stats.classes {
						assert.Contains(t, allowed, class, "a class that the fault should not produce")
					}

					requireRecovered(t, prov)
					stop()
					goroutinesBack(t, baseline)
				})
			}
		})
	}
}

func newSnapEnv(tb testing.TB, srv *e2eServer, id int64) *snapEnv {
	tb.Helper()

	env := &snapEnv{writer: seed(tb, srv.defaultOption()), prefix: "snap" + strconv.FormatInt(id, 10) + ":"}
	segs := map[string]valkeysegment.SegmentOptions{}

	for _, name := range segmenttest.SnapshotSegments() {
		segs[name] = valkeysegment.SegmentOptions{Key: env.setKey(name), VersionKey: env.prefix + name + ":version"}
	}

	prov, err := valkeysegment.Dial(
		srv.defaultOption(),
		&valkeysegment.Options{
			Segments: segs,
			Timeout:  e2eTimeout,
			Observer: nil,
			Atomic:   nil,
			Logger:   nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			MissingKey:       "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	require.NoError(tb, err)

	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), e2eTimeout)
		defer cancel()

		require.NoError(tb, prov.Shutdown(ctx))
	})

	env.prov = prov

	return env
}

func (e *snapEnv) setKey(name string) string { return e.prefix + "{" + name + "}" }

// seed replaces the set and bumps the version key, as the writer of a segment does.
func (e *snapEnv) seed(name string, ids []string) error {
	ctx := context.Background()

	err := e.writer.Do(ctx, e.writer.B().Del().Key(e.setKey(name)).Build()).Error()
	if err != nil {
		return fmt.Errorf("delete set: %w", err)
	}

	for start := 0; start < len(ids); start += seedChunk {
		err = e.writer.Do(ctx, e.writer.B().Sadd().Key(e.setKey(name)).
			Member(ids[start:min(start+seedChunk, len(ids))]...).Build()).Error()
		if err != nil {
			return fmt.Errorf("add members: %w", err)
		}
	}

	e.bumps++

	callErr := e.writer.Do(ctx, e.writer.B().Set().Key(e.prefix+name+":version").Value("v"+strconv.Itoa(e.bumps)).Build()).
		Error()
	if callErr != nil {
		return fmt.Errorf("set version: %w", callErr)
	}

	return nil
}

//nolint:paralleltest // the suite measures the allocations of the whole process in one case, and the stores are shared
func TestSnapshotAgainstRealStores(t *testing.T) {
	for _, image := range []string{valkeyImage, redisImage} {
		t.Run(image, func(t *testing.T) { //nolint:paralleltest // sequential: see the test
			srv := startServerImage(t, image)
			ids := &atomic.Int64{}

			t.Run("snapshot source suite", func(t *testing.T) {
				segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
					env := newSnapEnv(t, srv, ids.Add(1))

					return segmenttest.SnapshotFixture{Source: env.prov, Seed: env.seed, NoEmptySet: true}, nil
				})
			})

			t.Run("versioner suite", func(t *testing.T) {
				segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
					env := newSnapEnv(t, srv, ids.Add(1))

					return segmenttest.VersionerFixture{Versioner: env.prov, Seed: env.seed}, nil
				})
			})

			t.Run("a holder follows the writer", func(t *testing.T) {
				env := newSnapEnv(t, srv, ids.Add(1))
				holder, err := snapshot.New(
					snapAlpha,
					env.prov,
					snapshot.Options{Missing: "", MaxMembers: 0, MaxBytes: 0},
				)
				require.NoError(t, err)

				const members = 25_000

				big := make([]string, members)
				for i := range big {
					big[i] = "user-" + strconv.Itoa(i)
				}

				require.NoError(t, env.seed("alpha", big))
				require.NoError(t, holder.Refresh(context.Background()))
				assert.Equal(t, members, holder.Status().Members, "25 pages of SSCAN make one set")

				require.NoError(t, env.seed("alpha", []string{"only"}))
				require.NoError(t, holder.Refresh(context.Background()))
				assert.Equal(t, 1, holder.Status().Members, "the writer bumped the version, the holder pulled again")

				require.NoError(
					t,
					env.writer.Do(context.Background(), env.writer.B().Del().Key(env.setKey("alpha")).Build()).Error(),
				)
				require.NoError(t, holder.Refresh(context.Background()), "the version did not move: nothing is pulled")
				assert.Equal(t, 1, holder.Status().Members)
			})
		})
	}
}

//nolint:paralleltest // sequential: one container for each image
func TestInitRefusesAUserWithoutTheSnapshotCommands(t *testing.T) {
	for _, image := range []string{valkeyImage, redisImage} {
		t.Run(image, func(t *testing.T) { //nolint:paralleltest // see above
			srv := startServerImage(t, image)
			admin := seed(t, srv.defaultOption())
			ctx := context.Background()

			for user, commands := range map[string][]string{
				userLookup:   {"+ping", "+smismember", "+exists", "+get"},
				userSnapshot: {"+ping", "+smismember", "+exists", "+get", "+sscan"},
			} {
				require.NoError(t, admin.Do(ctx,
					admin.B().Arbitrary("ACL", "SETUSER", user, "on", ">pw", "~*").Args(commands...).Build()).Error())
			}

			segs := map[string]valkeysegment.SegmentOptions{
				snapAlpha: {Key: snapSetKey, VersionKey: "seg:alpha:version", Snapshot: true},
			}

			tests := []struct {
				user        string
				wantErrText string
			}{
				{user: userLookup, wantErrText: "the command SSCAN is not available"},
				{user: userSnapshot},
			}

			for _, tt := range tests {
				opt := srv.defaultOption()
				opt.Username, opt.Password = tt.user, "pw"

				prov, err := valkeysegment.Dial(
					opt,
					&valkeysegment.Options{
						Segments: segs,
						Timeout:  e2eTimeout,
						Observer: nil,
						Atomic:   nil,
						Logger:   nil,
						Tracing: tracing.Providers{
							TracerProvider: nil,
							MeterProvider:  nil,
							Propagator:     nil,
						},
						Now:              nil,
						Reconnects:       nil,
						KeyPrefix:        "",
						MissingKey:       "",
						Pipelining:       "",
						MaxIDBytes:       0,
						BlockingPipeline: 0,
						ConnWriteTimeout: 0,
						ConnectTimeout:   0,
						Retry:            false,
					},
				)
				require.NoError(t, err)

				t.Cleanup(func() {
					shutdownCtx, cancel := context.WithTimeout(context.Background(), e2eTimeout)
					defer cancel()

					require.NoError(t, prov.Shutdown(shutdownCtx))
				})

				err = prov.Init(ctx)
				if tt.wantErrText == "" {
					require.NoError(t, err, "the user %s may run every command", tt.user)

					continue
				}

				require.ErrorIs(t, err, valkeysegment.ErrInit)
				require.ErrorContains(t, err, tt.wantErrText)
			}
		})
	}
}
