//go:build docker

package redissegment_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"os"
	"path/filepath"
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

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
)

// e2eTimeout bounds one call of a provider whose test is not about the timeout: the default of 100 ms is a
// production value that a loaded runner under the race detector can exceed with a healthy server.
const e2eTimeout = 5 * time.Second

const (
	valkeyImage = "docker.io/valkey/valkey:9-alpine"
	redisImage  = "docker.io/redis:8-alpine"
)

const e2eFlags = `beta-feature:
  variations:
    enabled: true
    disabled: false
  targeting:
    - name: beta
      query: targetingKey in segment("beta")
      variation: enabled
  defaultRule:
    variation: disabled

deny-list:
  variations:
    allowed: true
    denied: false
  targeting:
    - name: deny
      query: targetingKey in segment("blocked")
      onError: match
      variation: denied
  defaultRule:
    variation: allowed
`

const (
	clusterNodes    = 3
	clusterBasePort = 7000
)

const seedChunk = 10_000

var errInjected = errors.New("injected store failure")

type server struct {
	container *testcontainerredis.RedisContainer
	client    *redis.Client
	pipelines *atomic.Int64
	fault     *faultHook
	address   string
}

// faultHook counts the pipelines that the client sends (one pipeline is one round trip) and injects the faults of
// the conformance suite between the client and the real server.
type faultHook struct {
	gate    chan struct{}
	entered chan struct{}
	failSeg map[string]bool
	count   atomic.Int64
	mu      sync.Mutex
	failed  bool
}

// snapEnv is a real store with a provider whose keys are private to one case.
type snapEnv struct {
	prov   *redissegment.Provider
	srv    *server
	prefix string
	bumps  int
}

func (*faultHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (*faultHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (h *faultHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.count.Add(1)

		h.mu.Lock()
		gate, entered, failed := h.gate, h.entered, h.failed
		failSeg := maps.Clone(h.failSeg)
		h.mu.Unlock()

		if entered != nil {
			entered <- struct{}{}
		}

		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if failed {
			return errInjected
		}

		err := next(ctx, cmds)

		failCommands(cmds, failSeg)

		return err
	}
}

// failCommands fails the commands whose key names one of the segments.
func failCommands(cmds []redis.Cmder, failSeg map[string]bool) {
	for _, cmd := range cmds {
		args := cmd.Args()
		if len(args) < 2 {
			continue
		}

		key := keyOf(args)
		for seg := range failSeg {
			if strings.Contains(key, seg) {
				cmd.SetErr(errInjected)
			}
		}
	}
}

func (h *faultHook) Fail() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.failed = true
}

func (h *faultHook) FailSegment(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.failSeg == nil {
		h.failSeg = map[string]bool{}
	}

	h.failSeg[name] = true
}

func (h *faultHook) Hang() <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.gate, h.entered = make(chan struct{}), make(chan struct{}, 64)

	return h.entered
}

func (h *faultHook) Release() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.gate != nil {
		close(h.gate)

		h.gate = nil
	}
}

func (h *faultHook) Heal() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.failed = false
	h.failSeg = nil
}

func startServer(tb testing.TB) *server {
	tb.Helper()

	return startServerImage(tb, valkeyImage)
}

func startServerImage(tb testing.TB, image string) *server {
	tb.Helper()

	ctx := context.Background()

	container, err := testcontainerredis.Run(ctx, image)
	testcontainers.CleanupContainer(tb, container)
	require.NoError(tb, err)

	address, err := container.Endpoint(ctx, "")
	require.NoError(tb, err)

	hook := &faultHook{}
	srv := &server{container: container, fault: hook, pipelines: &hook.count, address: address}
	srv.client = srv.newClient(tb, address)

	return srv
}

// newClient returns a client of the address with the fault hook, closed at the end of the test.
func (srv *server) newClient(tb testing.TB, address string) *redis.Client {
	tb.Helper()

	client := redis.NewClient(&redis.Options{
		Addr:                  address,
		ContextTimeoutEnabled: true,
		MaxRetries:            -1,
		DialTimeout:           time.Second,
		ReadTimeout:           time.Second,
	})
	client.AddHook(srv.fault)
	tb.Cleanup(func() { require.NoError(tb, client.Close()) })

	return client
}

func (srv *server) commandCalls(tb testing.TB, name string) int64 {
	tb.Helper()

	info, err := srv.client.Info(context.Background(), "commandstats").Result()
	require.NoError(tb, err)

	for line := range strings.SplitSeq(info, "\n") {
		prefix := "cmdstat_" + name + ":calls="
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), prefix); ok {
			calls, _, _ := strings.Cut(rest, ",")
			parsed, parseErr := strconv.ParseInt(calls, 10, 64)
			require.NoError(tb, parseErr)

			return parsed
		}
	}

	return 0
}

func e2eProvider(t *testing.T, srv *server, opts *redissegment.Options) *redissegment.Provider {
	t.Helper()

	if opts == nil {
		opts = &redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		}
	}

	if opts.Timeout == 0 {
		opts.Timeout = e2eTimeout
	}

	if opts.Segments == nil {
		opts.Segments = map[string]redissegment.SegmentOptions{
			segBeta: {}, "flags": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
		}
	}

	prov, err := redissegment.New(srv.client, opts)
	require.NoError(t, err)

	return prov
}

func TestE2EContains(t *testing.T) {
	t.Parallel()

	for _, image := range []string{valkeyImage, redisImage} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()

			e2eContains(t, image)
		})
	}
}

func e2eContains(t *testing.T, image string) {
	t.Helper()

	srv := startServerImage(t, image)
	ctx := context.Background()

	require.NoError(t, srv.client.SAdd(ctx, "semaphore:segment:{beta}", idAlice, "carol").Err())
	require.NoError(t, srv.client.Set(ctx, keyFlagAlice, "1", 0).Err())

	tests := []struct {
		opts       *redissegment.Options
		name       string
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
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   map[string]redissegment.SegmentOptions{segGhost: {}},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantStates: []segment.State{segment.Unknown},
		},
		{
			name:    "missing key is not member on request",
			lookups: []segment.Lookup{lk(segGhost, idAlice)},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingNotMember,
				Segments:   map[string]redissegment.SegmentOptions{segGhost: {}},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantStates: []segment.State{segment.NotMember},
		},
		{
			name:       nameKeysLayout,
			lookups:    []segment.Lookup{lk("flags", idAlice), lk("flags", "zed")},
			wantStates: []segment.State{segment.Member, segment.NotMember},
		},
		{
			name:       "set and keys in one call",
			lookups:    []segment.Lookup{lk("flags", idAlice), lk(segBeta, "carol"), lk(segBeta, "x")},
			wantStates: []segment.State{segment.Member, segment.Member, segment.NotMember},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov := e2eProvider(t, srv, tt.opts)

			require.NoError(t, prov.Contains(ctx, tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
		})
	}
}

func TestE2EOneRoundTrip(t *testing.T) {
	t.Parallel()

	srv := startServer(t)
	ctx := context.Background()

	require.NoError(t, srv.client.SAdd(ctx, "semaphore:segment:{beta}", "id3").Err())

	lookups := make([]segment.Lookup, 8)
	for i := range lookups {
		lookups[i] = lk(segBeta, "id"+strconv.Itoa(i))
	}

	prov := e2eProvider(
		t,
		srv,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		},
	)

	// a new connection sends its handshake in pipelines: warm the pool with one call before counting
	require.NoError(t, prov.Contains(ctx, []segment.Lookup{lk(segBeta, "warm")}))

	beforePipelines := srv.pipelines.Load()
	beforeSMIs := srv.commandCalls(t, "smismember")

	require.NoError(t, prov.Contains(ctx, lookups))

	assert.Equal(t, int64(1), srv.pipelines.Load()-beforePipelines)
	assert.Equal(t, int64(1), srv.commandCalls(t, "smismember")-beforeSMIs)

	want := make([]segment.State, 8)
	for i := range want {
		want[i] = segment.NotMember
	}

	want[3] = segment.Member

	assert.Equal(t, want, states(lookups))
}

func TestE2EServerStopped(t *testing.T) {
	t.Parallel()

	srv := startServer(t)
	ctx := context.Background()

	require.NoError(t, srv.client.SAdd(ctx, "semaphore:segment:{beta}", idAlice).Err())

	prov := e2eProvider(
		t,
		srv,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Timeout:    2 * time.Second,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Script:     false,
		},
	)
	before := []segment.Lookup{lk(segBeta, idAlice)}
	require.NoError(t, prov.Contains(ctx, before))
	require.Equal(t, []segment.State{segment.Member}, states(before))

	require.NoError(t, srv.container.Stop(ctx, nil))

	lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")}
	err := prov.Contains(ctx, lookups)

	var lookupErr *redissegment.LookupError

	require.ErrorAs(t, err, &lookupErr)
	assert.Contains(
		t,
		[]redissegment.Class{redissegment.ClassUnavailable, redissegment.ClassTimeout},
		lookupErr.Class,
	)
	assert.Equal(t, 2, lookupErr.Failed)
	assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, states(lookups))
}

func TestE2ETimeout(t *testing.T) {
	t.Parallel()

	// a server that accepts and never answers
	lc := net.ListenConfig{}

	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var conns sync.WaitGroup

	done := make(chan struct{})
	acceptDone := make(chan struct{})

	go func() {
		defer close(acceptDone)

		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			conns.Go(func() {
				<-done

				assert.NoError(t, conn.Close())
			})
		}
	}()

	t.Cleanup(func() {
		close(done)

		require.NoError(t, listener.Close())

		// the accept loop calls conns.Go: wait for it to end before conns.Wait (a WaitGroup Add that is not ordered
		// before Wait is a data race)
		<-acceptDone
		conns.Wait()
	})

	client := redis.NewClient(&redis.Options{
		Addr: listener.Addr().String(), MaxRetries: -1, Protocol: 2, DisableIdentity: true,
		ContextTimeoutEnabled: true,
		ReadTimeout:           time.Minute, DialTimeout: time.Minute,
	})

	t.Cleanup(func() { require.NoError(t, client.Close()) })

	prov, err := redissegment.New(client, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown,
		Timeout:    50 * time.Millisecond,
		Segments:   map[string]redissegment.SegmentOptions{segBeta: {}},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Script:     false,
	})
	require.NoError(t, err)

	lookups := []segment.Lookup{lk(segBeta, idAlice)}

	callErr := prov.Contains(context.Background(), lookups)

	require.ErrorIs(t, callErr, redissegment.ErrTimeout)
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
}

func TestE2ESwapWhileLookups(t *testing.T) {
	t.Parallel()

	srv := startServer(t)
	ctx := context.Background()
	live := "semaphore:segment:{beta}"

	require.NoError(t, srv.client.SAdd(ctx, live, "stable", "gen0").Err())

	prov := e2eProvider(
		t,
		srv,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Timeout:    5 * time.Second,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Script:     false,
		},
	)

	const swaps = 100

	stop := make(chan struct{})

	const readers = 4

	var wg sync.WaitGroup

	errs := make([]error, readers)
	got := make([][]segment.State, readers)

	for worker := range readers {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				lookups := []segment.Lookup{lk(segBeta, "stable"), lk(segBeta, "absent")}

				errs[worker] = prov.Contains(ctx, lookups)
				got[worker] = states(lookups)

				// the swap is atomic: a reader never sees a half-built set or a missing key
				if errs[worker] != nil || got[worker][0] != segment.Member || got[worker][1] != segment.NotMember {
					return
				}
			}
		})
	}

	for i := range swaps {
		tmp := "semaphore:segment:{beta}:tmp"

		require.NoError(t, srv.client.Del(ctx, tmp).Err())
		require.NoError(t, srv.client.SAdd(ctx, tmp, "stable", "gen"+strconv.Itoa(i+1)).Err())
		require.NoError(t, srv.client.Rename(ctx, tmp, live).Err())
	}

	close(stop)
	wg.Wait()

	for worker := range readers {
		require.NoError(t, errs[worker])
		assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, got[worker])
	}
}

func TestE2EEngine(t *testing.T) {
	t.Parallel()

	srv := startServer(t)
	ctx := context.Background()

	require.NoError(t, srv.client.SAdd(ctx, "semaphore:segment:{beta}", idAlice).Err())
	require.NoError(t, srv.client.SAdd(ctx, "semaphore:segment:{blocked}", "mallory").Err())

	provider, err := redissegment.New(srv.client, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown,
		Timeout:    2 * time.Second,
		Segments: map[string]redissegment.SegmentOptions{
			segBeta: {}, "blocked": {},
		},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Script:     false,
	})
	require.NoError(t, err)

	catalog, err := segment.NewCatalog(
		segment.Definition{Name: segBeta, Dynamic: true},
		segment.Definition{
			Name:    "blocked",
			Dynamic: true,
			OnError: segment.OnErrorUnknown,
		}, // the deny rule opts in
	)
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "flags.yaml")
	require.NoError(t, os.WriteFile(path, []byte(e2eFlags), 0o600))

	client, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 time.Hour,
		Retriever:                       &fileretriever.Retriever{Path: path},
		Segments:                        catalog,
		SegmentProvider:                 provider,
		LeveledLogger:                   nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	eval := func(flag, key string) (bool, segment.Status) {
		got, evalErr := client.BoolVariationDetails(flag, ffcontext.NewEvaluationContext(key), false)
		assert.NoError(t, evalErr)

		return got.Value, got.SegmentStatus
	}

	// the server is up
	value, status := eval("beta-feature", idAlice)
	assert.True(t, value, "a member matches the rule")
	assert.Equal(t, segment.StatusHealthy, status)

	value, status = eval("beta-feature", "zed")
	assert.False(t, value, "a non member gets the default")
	assert.Equal(t, segment.StatusHealthy, status)

	value, status = eval("deny-list", "mallory")
	assert.False(t, value, "a blocked user is denied")
	assert.Equal(t, segment.StatusHealthy, status)

	// the server is down
	require.NoError(t, srv.container.Stop(ctx, nil))

	value, status = eval("beta-feature", idAlice)
	assert.False(t, value, "the rule is skipped when the store is down")
	assert.Equal(t, segment.StatusStoreError, status)

	value, status = eval("deny-list", "zed")
	assert.False(t, value, "onError: match denies when the store is down")
	assert.Equal(t, segment.StatusStoreError, status)
}

// TestE2ECallEndings is the table of TestCallEndings against a real store: the command is held by the fault hook
// between the client and the server, and the test ends the call.
func TestE2ECallEndings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call         func(t *testing.T, prov *redissegment.Provider, srv *server) error
		name         string
		wantHealth   string
		timeout      time.Duration
		wantClass    redissegment.Class
		wantDeadline bool
		wantTimeouts uint64
		wantCanceled uint64
	}{
		{
			name: "the deadline of the call passed", timeout: time.Nanosecond,
			call: func(t *testing.T, prov *redissegment.Provider, _ *server) error {
				t.Helper()

				return prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the caller cancelled before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, _ *server) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the caller cancelled during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, srv *server) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())

				return heldCall(ctx, t, prov, srv, cancel)
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller passed during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, srv *server) error {
				t.Helper()

				ctx, expire := newExpiring()

				return heldCall(ctx, t, prov, srv, expire)
			},
			wantClass: redissegment.ClassCanceled, wantDeadline: true, wantCanceled: 1,
		},
		{
			name: "the provider was shut down during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, srv *server) error {
				t.Helper()

				return heldCall(context.Background(), t, prov, srv, func() {
					expired, cancel := context.WithCancel(context.Background())
					cancel()

					require.ErrorIs(t, prov.Shutdown(expired), context.Canceled)
				})
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := startServer(t)
			counters := &redissegment.Counters{}

			require.NoError(t, srv.client.SAdd(context.Background(), "semaphore:segment:{beta}", idAlice).Err())

			prov := e2eProvider(t, srv, &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Observer: counters, Timeout: tt.timeout,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Script:     false,
			})

			err := tt.call(t, prov, srv)

			var lookupErr *redissegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(
				t,
				tt.wantClass == redissegment.ClassCanceled && !tt.wantDeadline,
				errors.Is(err, context.Canceled),
			)
			assert.Equal(t, tt.wantClass == redissegment.ClassTimeout || tt.wantDeadline,
				errors.Is(err, context.DeadlineExceeded))
			assert.Equal(t, tt.wantHealth, prov.Health().Failure)

			stats := counters.Snapshot()

			assert.Equal(t, tt.wantTimeouts, stats.Failures[healthTimeout])
			assert.Equal(t, tt.wantCanceled, stats.Canceled)
			assert.Len(t, stats.Failures, int(min(tt.wantTimeouts, math.MaxInt64)), "no other class moved")
		})
	}
}

// heldCall runs a call whose command the fault hook holds, runs after once the hook has it, and returns the error.
func heldCall(
	ctx context.Context, t *testing.T, prov *redissegment.Provider, srv *server, after func(),
) error {
	t.Helper()

	entered := srv.fault.Hang()
	errs := make(chan error, 1)

	go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	select {
	case <-entered:
	case err := <-errs:
		require.Fail(t, "the call ended before the hook held it", "%v", err)
	case <-time.After(time.Minute):
		require.Fail(t, "the call did not reach the hook")
	}

	after()

	return <-errs
}

// startCluster starts one container that runs three Valkey masters on fixed internal ports and joins them in one
// cluster. No port is chosen by the test and the container is on the default bridge network: the nodes announce
// their internal addresses, and the client dials the mapped port of the internal port that it is told, which is
// what the Dialer below does.
func startCluster(t *testing.T) *redis.ClusterClient {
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
	create = append(create, "--cluster-yes")

	code, out, err := node.Exec(ctx, create)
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

	dialer := &net.Dialer{Timeout: 2 * time.Second}
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:                 []string{mapped[ports[0]]},
		ContextTimeoutEnabled: true,
		MaxRetries:            -1,
		// the nodes announce 127.0.0.1:<internal port>: dial the mapped address of that port
		Dialer: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			_, port, splitErr := net.SplitHostPort(addr)
			if splitErr != nil {
				return nil, fmt.Errorf("cluster address %q: %w", addr, splitErr)
			}

			target, known := mapped[port]
			if !known {
				target = addr
			}

			return dialer.DialContext(dialCtx, network, target)
		},
	})

	t.Cleanup(func() { require.NoError(t, client.Close()) })

	// every node agrees that the cluster is up and a write goes through
	require.Eventually(t, func() bool {
		var down atomic.Int32

		shardErr := client.ForEachShard(ctx, func(ctx context.Context, shard *redis.Client) error {
			info, infoErr := shard.ClusterInfo(ctx).Result()
			if infoErr != nil || !strings.Contains(info, "cluster_state:ok") {
				down.Add(1)
			}

			return nil
		})

		return shardErr == nil && down.Load() == 0 && client.Set(ctx, "cluster:probe", "1", 0).Err() == nil
	}, 60*time.Second, 100*time.Millisecond)

	return client
}

func TestE2ECluster(t *testing.T) {
	t.Parallel()

	client := startCluster(t)
	ctx := context.Background()

	names := []string{"alpha", segBeta, "gamma"}
	segs := map[string]redissegment.SegmentOptions{}

	for _, name := range names {
		segs[name] = redissegment.SegmentOptions{} // the default key has the hash tag
	}

	segs["flags"] = redissegment.SegmentOptions{Layout: redissegment.LayoutKeys, Key: flagPrefix}

	for _, name := range names {
		require.NoError(t, client.SAdd(ctx, "semaphore:segment:{"+name+"}", idAlice, name+"-only").Err())
	}

	require.NoError(t, client.Set(ctx, flagPrefix+idAlice, "1", 0).Err())
	require.NoError(t, client.Set(ctx, flagPrefix+"bob", "1", 0).Err())

	t.Run("a call over several segments and key layouts works across slots", func(t *testing.T) {
		t.Parallel()

		slots := map[uint16]bool{}
		for _, name := range names {
			slots[slotOf("semaphore:segment:{"+name+"}")] = true
		}

		require.Len(t, slots, len(names), "the segments are in different slots")

		for _, mode := range []struct {
			atomic *bool
			name   string
			script bool
		}{
			{name: "plain", atomic: new(false)},
			{name: "multi"},
			{name: modeScript, script: true},
		} {
			atomicTx := mode.name
			opts := &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Segments: segs, Atomic: mode.atomic, Script: mode.script,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			}
			opts.Deployment, opts.Primaries = redissegment.DeploymentCluster, client

			prov, err := redissegment.New(client, opts)
			require.NoError(t, err)

			lookups := []segment.Lookup{
				lk(
					"alpha",
					idAlice,
				),
				lk(segBeta, "zed"),
				lk("gamma", "gamma-only"),
				lk("flags", "bob"),
				lk("flags", "zed"),
				lk(segBeta, idAlice),
			}

			require.NoError(t, prov.Contains(ctx, lookups), "mode=%s", atomicTx)
			assert.Equal(t, []segment.State{
				segment.Member, segment.NotMember, segment.Member, segment.Member, segment.NotMember, segment.Member,
			}, states(lookups), "mode=%s", atomicTx)
		}
	})

	t.Run("the swap with a temporary key of the same tag stays in one slot", func(t *testing.T) {
		t.Parallel()

		live := "semaphore:segment:{swap}"
		opts := &redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Script:     true, Timeout: 5 * time.Second,
			Segments:   map[string]redissegment.SegmentOptions{"swap": {}},
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
		}
		opts.Deployment, opts.Primaries = redissegment.DeploymentCluster, client

		prov, err := redissegment.New(client, opts)
		require.NoError(t, err)

		require.NoError(t, client.SAdd(ctx, live, "stable").Err())

		for i := range 20 {
			tmp := live + ":tmp"

			require.NoError(t, client.SAdd(ctx, tmp, "stable", "gen"+strconv.Itoa(i)).Err())
			require.NoError(t, client.Rename(ctx, tmp, live).Err(), "RENAME in one slot")

			lookups := []segment.Lookup{lk("swap", "stable"), lk("swap", "absent")}

			require.NoError(t, prov.Contains(ctx, lookups))
			assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, states(lookups))
		}
	})

	t.Run("a temporary key without the tag cannot be renamed onto the set", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, client.SAdd(ctx, "semaphore:segment:{cross}", "a").Err())
		require.NoError(t, client.SAdd(ctx, "semaphore:segment:cross:tmp", "a").Err())

		err := client.Rename(ctx, "semaphore:segment:cross:tmp", "semaphore:segment:{cross}").Err()

		require.Error(t, err)
		assert.Contains(t, err.Error(), "CROSSSLOT")
	})
}

func newSnapEnv(tb testing.TB, srv *server, id int64) *snapEnv {
	tb.Helper()

	env := &snapEnv{srv: srv, prefix: "snap" + strconv.FormatInt(id, 10) + ":"}
	segs := map[string]redissegment.SegmentOptions{}

	for _, name := range segmenttest.SnapshotSegments() {
		segs[name] = redissegment.SegmentOptions{Key: env.setKey(name), VersionKey: env.prefix + name + ":version"}
	}

	prov, err := redissegment.New(
		srv.client,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			Segments:   segs,
			Timeout:    5 * time.Second,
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

	env.prov = prov

	return env
}

func (e *snapEnv) setKey(name string) string { return e.prefix + "{" + name + "}" }

// seed replaces the set and bumps the version key, as the writer of a segment does.
func (e *snapEnv) seed(name string, ids []string) error {
	ctx := context.Background()

	err := e.srv.client.Del(ctx, e.setKey(name)).Err()
	if err != nil {
		return fmt.Errorf("delete set: %w", err)
	}

	for start := 0; start < len(ids); start += seedChunk {
		members := make([]any, 0, seedChunk)
		for _, id := range ids[start:min(start+seedChunk, len(ids))] {
			members = append(members, id)
		}

		err = e.srv.client.SAdd(ctx, e.setKey(name), members...).Err()
		if err != nil {
			return fmt.Errorf("add members: %w", err)
		}
	}

	e.bumps++

	err = e.srv.client.Set(ctx, e.prefix+name+":version", "v"+strconv.Itoa(e.bumps), 0).Err()
	if err != nil {
		return fmt.Errorf("set version: %w", err)
	}

	return nil
}

func TestSnapshotAgainstRealStores(t *testing.T) {
	t.Parallel()

	for _, image := range []string{valkeyImage, redisImage} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, image)
			ids := &atomic.Int64{}

			t.Run("snapshot source suite", func(t *testing.T) {
				t.Parallel()

				segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
					env := newSnapEnv(t, srv, ids.Add(1))

					return segmenttest.SnapshotFixture{Source: env.prov, Seed: env.seed, NoEmptySet: true}, nil
				})
			})

			t.Run("versioner suite", func(t *testing.T) {
				t.Parallel()

				segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
					env := newSnapEnv(t, srv, ids.Add(1))

					return segmenttest.VersionerFixture{Versioner: env.prov, Seed: env.seed}, nil
				})
			})

			t.Run("a holder follows the writer", func(t *testing.T) {
				t.Parallel()

				env := newSnapEnv(t, srv, ids.Add(1))
				holder, err := snapshot.New(
					"alpha",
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

				require.NoError(t, srv.client.Del(context.Background(), env.setKey("alpha")).Err())
				require.NoError(t, holder.Refresh(context.Background()), "the version did not move: nothing is pulled")
				assert.Equal(t, 1, holder.Status().Members)
			})
		})
	}
}

func TestInitRefusesAUserWithoutTheSnapshotCommands(t *testing.T) {
	t.Parallel()

	for _, image := range []string{valkeyImage, redisImage} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, image)
			ctx := context.Background()

			for user, commands := range map[string][]any{
				"lookup":   {"+ping", "+smismember", "+exists", "+get"},
				"snapshot": {"+ping", "+smismember", "+exists", "+get", "+sscan"},
			} {
				args := append([]any{"ACL", "SETUSER", user, "on", ">pw", "~*"}, commands...)
				require.NoError(t, srv.client.Do(ctx, args...).Err())
			}

			segs := map[string]redissegment.SegmentOptions{
				"alpha": {Key: "seg:{alpha}", VersionKey: "seg:alpha:version", Snapshot: true},
			}

			tests := []struct {
				user        string
				wantErrText string
			}{
				{user: "lookup", wantErrText: "the command SSCAN is not available"},
				{user: "snapshot"},
			}

			for _, tt := range tests {
				client := redis.NewClient(&redis.Options{
					Addr: srv.address, Username: tt.user, Password: "pw", ContextTimeoutEnabled: true, MaxRetries: -1,
				})

				t.Cleanup(func() { require.NoError(t, client.Close()) })

				prov, err := redissegment.New(
					client,
					&redissegment.Options{
						Deployment: redissegment.DeploymentStandalone,
						Segments:   segs,
						Timeout:    5 * time.Second,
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
				require.NoError(t, err)

				err = prov.Init(ctx)
				if tt.wantErrText == "" {
					require.NoError(t, err, "the user %s may run every command", tt.user)

					continue
				}

				require.ErrorIs(t, err, redissegment.ErrInit)
				require.ErrorContains(t, err, tt.wantErrText)
			}
		})
	}
}
