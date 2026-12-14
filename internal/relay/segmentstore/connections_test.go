package segmentstore_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	connFast       = "fast"
	kindRedis      = "redis"
	kindValkey     = "valkey"
	segAudience    = "audience"
	connCache      = "cache"
	kindFile       = "file"
	memberAlice    = "alice"
	stateError     = "error"
	stateConnected = "connected"
	fileDoc        = `version: 2
connections:
  control: {type: file, path: /tmp/control}
  cache: {type: redis, addresses: ["127.0.0.1:1"], password: {fromEnv: SEGPASS}, tls: {enable: true}}
  fast: {type: valkey, addresses: ["127.0.0.1:1"], forceSingleClient: true, atomic: false,
    timeouts: {connect: 200ms, io: 2s}}
  tuned: {type: redis, addresses: ["127.0.0.1:1"], db: 2, maxRetries: -1, poolSize: 4, lookupTimeout: 50ms,
    keyPrefix: "p:", atomic: true, timeouts: {connect: 1s, read: 1s, write: 1s}}
  quick: {type: redis, addresses: ["127.0.0.1:1"], lookupTimeout: 10ms}
`
	waitFor = 10 * time.Second
	tick    = 5 * time.Millisecond
)

var errDial = errors.New("dial refused")

// fakeHandle is a connected store over an in-memory source.
type fakeHandle struct {
	source      *segmenttest.MemorySource
	bindErr     error
	closeErr    error
	closed      atomic.Bool
	binds       atomic.Int32
	noVersioner bool
	noSource    bool
	noSizer     bool
	failSize    bool
}

func (h *fakeHandle) Bind(segment.MissingKey, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	h.binds.Add(1)

	if h.bindErr != nil {
		return nil, h.bindErr
	}

	if h.noVersioner {
		return &segmentruntime.Binding{Provider: h.source}, nil
	}

	var source segment.SnapshotSource
	if !h.noSource {
		source = h.source
	}

	binding := &segmentruntime.Binding{Provider: h.source, Versioner: h.source, Source: source}
	if !h.noSizer {
		binding.Sizer = h.source
	}

	return binding, nil
}

func (h *fakeHandle) Close() error {
	h.closed.Store(true)

	return h.closeErr
}

// secretEnv has the password of the connections, and nothing else.
func secretEnv(name string) (string, bool) {
	if name == "SEGPASS" {
		return "secret", true
	}

	return "", false
}

func parseDoc(tb testing.TB) *bootstrap.Config {
	tb.Helper()

	cfg, err := bootstrap.Parse([]byte(fileDoc), nil, bootstrap.LoadOptions{LookupEnv: secretEnv})
	require.NoError(tb, err)

	return cfg
}

func stateOf(conns *segmentstore.Connections, name string) string {
	for _, state := range conns.States() {
		if state.Name == name {
			return state.State
		}
	}

	return ""
}

// Bind marks a connection as needed and refuses a name that cannot serve segments.
func TestConnectionsBind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		conn      string
		wantErr   error
		wantState string
	}{
		{name: kindRedis, conn: connCache, wantState: "connecting"},
		{name: "unknown", conn: "nowhere", wantErr: segmentstore.ErrUnknownConnection, wantState: "idle"},
		{name: kindFile, conn: "control", wantErr: segmentstore.ErrCannotServe, wantState: "idle"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t)})
			binding, err := conns.Bind(tt.conn, "", nil)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, binding)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, binding.Provider)
			}

			assert.Equal(t, tt.wantState, stateOf(conns, connCache), "only a bound connection is needed")
		})
	}
}

// The binding of a connection carries its lookupTimeout as the bound of a lookup (the resolver ends its wait there),
// for Valkey and Redis alike; a connection that sets none carries the default.
func TestConnectionsBindCarriesTheLookupBound(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(`version: 2
connections:
  vset: {type: valkey, addresses: ["127.0.0.1:1"], lookupTimeout: 25ms}
  vdefault: {type: valkey, addresses: ["127.0.0.1:1"]}
  rset: {type: redis, addresses: ["127.0.0.1:1"], lookupTimeout: 10ms}
  rdefault: {type: redis, addresses: ["127.0.0.1:1"]}
`), nil, bootstrap.LoadOptions{LookupEnv: secretEnv})
	require.NoError(t, err)

	tests := []struct {
		name      string
		conn      string
		wantBound time.Duration
	}{
		{name: "valkey with a lookupTimeout", conn: "vset", wantBound: 25 * time.Millisecond},
		{name: "valkey without", conn: "vdefault", wantBound: bootstrap.DefaultLookupTimeout},
		{name: "redis with a lookupTimeout", conn: "rset", wantBound: 10 * time.Millisecond},
		{name: "redis without", conn: "rdefault", wantBound: bootstrap.DefaultLookupTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conns := segmentstore.NewConnections(cfg, &segmentstore.Options{Kinds: testKinds(t)})
			binding, bindErr := conns.Bind(tt.conn, segment.MissingNotMember, nil)

			require.NoError(t, bindErr)
			assert.Equal(t, tt.wantBound, binding.LookupBound)
		})
	}
}

// A connection that is needed is dialled by the loop, never by Bind: the lookups are Unknown with ErrNotConnected
// until it is up, a failing dial is retried and logged once, the lookups work when it succeeds, and Shutdown closes
// the client and stops the loop with the context.
func TestConnectionsRun(t *testing.T) {
	t.Parallel()

	var (
		allow  atomic.Bool
		handle = &fakeHandle{source: segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})}
	)

	cfg := parseDoc(t)
	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) {
				if !allow.Load() {
					return nil, errDial
				}

				return handle, nil
			},
		},
	})

	binding, err := conns.Bind(
		connCache,
		segment.MissingNotMember,
		[]segmentruntime.BoundDefinition{{Name: segAudience}},
	)
	require.NoError(t, err)

	lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}
	require.ErrorIs(t, binding.Provider.Contains(t.Context(), lookups), segmentstore.ErrNotConnected)
	assert.Equal(t, segment.Unknown, lookups[0].State)

	_, err = binding.Versioner.Version(t.Context(), segAudience)
	require.ErrorIs(t, err, segmentstore.ErrNotConnected)

	_, err = binding.Sizer.Size(t.Context(), segAudience)
	require.ErrorIs(t, err, segmentstore.ErrNotConnected)

	reporter := binding.Provider.Capabilities().Health
	require.NotNil(t, reporter)
	assert.Equal(t, "unavailable", reporter.Health().Failure)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateError }, waitFor, tick,
		"a failing dial is an error state, retried")

	allow.Store(true)

	require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick,
		"the dial is retried until it works")

	require.NoError(t, binding.Provider.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, int32(1), handle.binds.Load(), "the client is bound once for the generation")

	version, err := binding.Versioner.Version(t.Context(), segAudience)
	require.NoError(t, err)
	assert.NotEmpty(t, version)

	cancel()

	select {
	case <-done:
	case <-time.After(waitFor):
		assert.Fail(t, "the loop did not stop when its context ended")
	}

	require.NoError(t, conns.Shutdown(t.Context()))
	assert.True(t, handle.closed.Load(), "the client is closed by Shutdown")
	assert.Equal(t, "closed", stateOf(conns, connCache), "the client is gone after Shutdown")
	assert.Equal(t, "closed", stateOf(conns, connFast))
}

// A connection that becomes needed after the loop started is dialled at once, not at the next tick: a retry interval
// of an hour never delays the first dial (the first requests of a healthy store would answer STORE_ERROR).
func TestConnectionsRunDialsAtOnceWhenBound(t *testing.T) {
	t.Parallel()

	handle := &fakeHandle{source: segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})}
	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: time.Hour,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) { return handle, nil },
			connFast:  func(context.Context) (segmentstore.Handle, error) { return nil, errDial },
		},
	})

	// a connection that fails shows that the first pass of the loop ran
	_, err := conns.Bind(connFast, segment.MissingNotMember, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	require.Eventually(t, func() bool { return stateOf(conns, connFast) == stateError }, waitFor, tick,
		"the first pass ran, and the other connection was idle")
	require.Equal(t, "idle", stateOf(conns, connCache))

	_, err = conns.Bind(connCache, segment.MissingNotMember, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick,
		"the bound connection is dialled without waiting for the retry interval")
}

// A dial that ignores its context does not hold the loop: Run returns when its context ends, and the client that
// arrives later is closed, never left open. The same when Shutdown comes while the dial runs.
func TestConnectionsDialThatBlocks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		stop      func(cancel context.CancelFunc, conns *segmentstore.Connections)
		name      string
		wantState string
	}{
		{
			name: "context ends", wantState: "connecting",
			stop: func(cancel context.CancelFunc, _ *segmentstore.Connections) { cancel() },
		},
		{
			name:      "shutdown",
			wantState: "closed",
			stop: func(_ context.CancelFunc, conns *segmentstore.Connections) {
				// the dial has not returned and the shutdown has no time to wait for it: it says so
				ended, end := context.WithCancel(context.Background())
				end()

				assert.ErrorIs(t, conns.Shutdown(ended), context.Canceled)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				handle  = &fakeHandle{source: segmenttest.NewMemorySource(nil)}
				entered = make(chan struct{})
				release = make(chan struct{})
			)

			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
				RetryInterval: tick,
				Dialers: map[string]segmentstore.Dialer{
					connCache: func(context.Context) (segmentstore.Handle, error) {
						close(entered)
						<-release // ignores the context, as a client that dials while it is created

						return handle, nil
					},
				},
			})

			_, err := conns.Bind(connCache, segment.MissingNotMember, nil)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			done := make(chan struct{})

			go func() {
				defer close(done)

				conns.Run(ctx)
			}()

			select {
			case <-entered:
			case <-time.After(waitFor):
				require.FailNow(t, "the dial did not start")
			}

			tt.stop(cancel, conns)
			cancel()

			select {
			case <-done:
			case <-time.After(waitFor):
				require.FailNow(t, "Run did not return while the dial was blocked")
			}

			close(release)

			require.Eventually(t, handle.closed.Load, waitFor, tick, "the client that arrived late is closed")
			assert.Equal(t, tt.wantState, stateOf(conns, connCache))
		})
	}
}

// What a connected store can do wrong: no version source, a provider that reports no health, a bind that fails, a
// client that does not close.
func TestConnectionsBindingEdges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handle          *fakeHandle
		check           func(t *testing.T, binding *segmentruntime.Binding)
		wantShutdownErr error
		name            string
	}{
		{
			name: "no version source", handle: &fakeHandle{noVersioner: true},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				_, err := binding.Versioner.Version(t.Context(), segAudience)
				require.ErrorIs(t, err, segment.ErrNoVersion)
			},
		},
		{
			name: "members of a set", handle: &fakeHandle{},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				var got []string

				for id, err := range binding.Source.Members(t.Context(), segAudience) {
					require.NoError(t, err)

					got = append(got, id)
				}

				assert.Equal(t, []string{memberAlice}, got)
			},
		},
		{
			name: "size of a set", handle: &fakeHandle{},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				size, err := binding.Sizer.Size(t.Context(), segAudience)
				require.NoError(t, err)
				assert.Equal(t, 1, size)
			},
		},
		{
			name: "size of a segment the store does not hold", handle: &fakeHandle{},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				_, err := binding.Sizer.Size(t.Context(), "nope")
				require.NoError(t, err, "a segment the store does not hold has no member")
			},
		},
		{
			name: "size of a store that fails", handle: &fakeHandle{failSize: true},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				_, err := binding.Sizer.Size(t.Context(), segAudience)
				require.ErrorIs(t, err, errDial)
			},
		},
		{
			name: "size of a store that cannot count", handle: &fakeHandle{noSizer: true},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				_, err := binding.Sizer.Size(t.Context(), segAudience)
				require.ErrorIs(t, err, segmentstore.ErrCannotServe)
			},
		},
		{
			name: "members of a store that cannot list them", handle: &fakeHandle{noSource: true},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				var errs []error

				for _, err := range binding.Source.Members(t.Context(), segAudience) {
					errs = append(errs, err)
				}

				require.Len(t, errs, 1)
				require.ErrorIs(t, errs[0], segmentstore.ErrCannotServe)
			},
		},
		{
			name: "provider without health", handle: &fakeHandle{},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}
				require.NoError(t, binding.Provider.Contains(t.Context(), lookups))

				reporter := binding.Provider.Capabilities().Health
				require.NotNil(t, reporter)
				assert.Equal(t, segment.Health{Ready: true}, reporter.Health())
			},
		},
		{
			name: "no traffic yet", handle: &fakeHandle{},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				reporter := binding.Provider.Capabilities().Health
				require.NotNil(t, reporter)
				assert.Equal(t, segment.Health{Ready: true}, reporter.Health(), "a connected store is not failing")
			},
		},
		{
			name: "bind fails", handle: &fakeHandle{bindErr: errDial},
			check: func(t *testing.T, binding *segmentruntime.Binding) {
				t.Helper()

				lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}
				require.ErrorIs(t, binding.Provider.Contains(t.Context(), lookups), errDial)
				require.ErrorIs(t, binding.Provider.Contains(t.Context(), lookups), errDial, "the bind is tried again")
			},
		},
		{
			name: "close fails", handle: &fakeHandle{closeErr: errDial}, wantShutdownErr: errDial,
			check: func(*testing.T, *segmentruntime.Binding) {},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.handle.source = segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})
			if tt.handle.failSize {
				tt.handle.source.Fail(segmenttest.OpSize, errDial)
			}

			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
				RetryInterval: tick,
				Dialers: map[string]segmentstore.Dialer{
					connCache: func(context.Context) (segmentstore.Handle, error) { return tt.handle, nil },
				},
			})

			binding, err := conns.Bind(connCache, segment.MissingNotMember, nil)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			done := make(chan struct{})

			go func() {
				defer close(done)

				conns.Run(ctx)
			}()

			require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)
			tt.check(t, binding)
			cancel()

			select {
			case <-done:
			case <-time.After(waitFor):
				require.FailNow(t, "the loop did not stop")
			}

			err = conns.Shutdown(t.Context())
			if tt.wantShutdownErr != nil {
				require.ErrorIs(t, err, tt.wantShutdownErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// The connections are dialled apart: a store that does not answer does not delay the others.
func TestConnectionsDialInParallel(t *testing.T) {
	t.Parallel()

	var (
		release = make(chan struct{})
		entered = make(chan struct{})
		fast    = &fakeHandle{source: segmenttest.NewMemorySource(nil)}
		slow    = &fakeHandle{source: segmenttest.NewMemorySource(nil)}
	)

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(ctx context.Context) (segmentstore.Handle, error) {
				close(entered)

				select {
				case <-release:
					return slow, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
			connFast: func(context.Context) (segmentstore.Handle, error) { return fast, nil },
		},
	})

	for _, name := range []string{connCache, connFast} {
		_, err := conns.Bind(name, segment.MissingNotMember, nil)
		require.NoError(t, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	select {
	case <-entered:
	case <-time.After(waitFor):
		require.FailNow(t, "the slow dial did not start")
	}

	require.Eventually(t, func() bool { return stateOf(conns, connFast) == stateConnected }, waitFor, tick,
		"the healthy connection connects while the other dial is blocked")
	assert.Equal(t, "connecting", stateOf(conns, connCache))

	close(release)

	require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)
	cancel()

	select {
	case <-done:
	case <-time.After(waitFor):
		require.FailNow(t, "the loop did not stop")
	}
}

// The members of a set cannot be read before the connection is up: the stream yields the error once and ends.
func TestConnectionsMembersBeforeTheConnectionIsUp(t *testing.T) {
	t.Parallel()

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t)})

	binding, err := conns.Bind(connCache, segment.MissingNotMember, nil)
	require.NoError(t, err)

	var errs []error

	for _, err := range binding.Source.Members(t.Context(), segAudience) {
		errs = append(errs, err)
	}

	require.Len(t, errs, 1)
	require.ErrorIs(t, errs[0], segmentstore.ErrNotConnected)
}

// gatedDial is a dialer that blocks on a channel: every call announces itself on entered, then waits for the test to
// give it its answer on release.
type gatedDial struct {
	entered chan struct{}
	release chan error
	handle  *fakeHandle
	dial    segmentstore.Dialer
}

func newGatedDial() *gatedDial {
	gated := &gatedDial{
		entered: make(chan struct{}, 8), release: make(chan error, 8),
		handle: &fakeHandle{source: segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})},
	}

	gated.dial = func(ctx context.Context) (segmentstore.Handle, error) {
		gated.entered <- struct{}{}

		select {
		case err := <-gated.release:
			if err != nil {
				return nil, err
			}

			return gated.handle, nil
		case <-ctx.Done():
			return nil, fmt.Errorf("gated dial: %w", ctx.Err())
		}
	}

	return gated
}

// runGated starts the loop with a gated dialer for the connection and binds a generation to it.
func runGated(t *testing.T, gated *gatedDial) *segmentruntime.Binding {
	t.Helper()

	// the wait never ends by itself: these tests end it by the dial or by the context
	binding, start := gatedRig(t, gated, connCache, func(time.Duration) <-chan time.Time { return nil })
	start()

	return binding
}

// gatedRig binds a generation to the gated connection and returns the function that starts the loop and waits for
// its first pass, so that a test can look up before the loop runs. timer replaces the timer of the wait (nil: real).
func gatedRig(
	t *testing.T, gated *gatedDial, conn string, timer func(time.Duration) <-chan time.Time,
) (*segmentruntime.Binding, func()) {
	t.Helper()

	// a probe connection shows that the loop runs: it is dialled by the first pass
	probed := make(chan struct{}, 1)

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: tick, Timer: timer,
		Dialers: map[string]segmentstore.Dialer{
			conn: gated.dial,
			connFast: func(context.Context) (segmentstore.Handle, error) {
				select {
				case probed <- struct{}{}:
				default:
				}

				return nil, errDial
			},
		},
	})

	_, err := conns.Bind(connFast, segment.MissingNotMember, nil)
	require.NoError(t, err)

	binding, err := conns.Bind(conn, segment.MissingNotMember, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	start := func() {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})

		go func() {
			defer close(done)

			conns.Run(ctx)
		}()

		t.Cleanup(func() {
			cancel()
			<-done
		})

		awaitSignal(t, probed)
	}

	return binding, start
}

type lookupResult struct {
	err   error
	state segment.State
}

// lookupAsync runs one lookup and reports its result.
func lookupAsync(ctx context.Context, binding *segmentruntime.Binding) <-chan lookupResult {
	out := make(chan lookupResult, 1)

	go func() {
		lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}
		err := binding.Provider.Contains(ctx, lookups)

		out <- lookupResult{err: err, state: lookups[0].State}
	}()

	return out
}

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(waitFor):
		require.FailNow(t, "the signal did not arrive")
	}
}

func awaitLookup(t *testing.T, ch <-chan lookupResult) lookupResult {
	t.Helper()

	select {
	case got := <-ch:
		return got
	case <-time.After(waitFor):
		require.FailNow(t, "the lookup did not end")
	}

	return lookupResult{}
}

// A lookup that arrives while the first dial of its connection is under way waits for the dial, and gets the answer of
// the store, not an error.
func TestLookupDuringTheFirstDialWaitsForIt(t *testing.T) {
	t.Parallel()

	gated := newGatedDial()
	binding := runGated(t, gated)

	awaitSignal(t, gated.entered)

	result := lookupAsync(t.Context(), binding)

	gated.release <- nil

	got := awaitLookup(t, result)
	require.NoError(t, got.err)
	assert.Equal(t, segment.Member, got.state)
}

// When the first dial fails, the lookup that waited gets the store error: not connected.
func TestLookupDuringTheFirstDialGetsTheStoreErrorWhenItFails(t *testing.T) {
	t.Parallel()

	gated := newGatedDial()
	binding := runGated(t, gated)

	awaitSignal(t, gated.entered)

	result := lookupAsync(t.Context(), binding)

	gated.release <- errDial

	got := awaitLookup(t, result)
	require.ErrorIs(t, got.err, segmentstore.ErrNotConnected)
	assert.Equal(t, segment.Unknown, got.state)
}

// A caller whose context ends while it waits leaves at once, with the cause of the context.
func TestLookupLeavesWhenItsContextEndsDuringTheFirstDial(t *testing.T) {
	t.Parallel()

	gated := newGatedDial()
	binding := runGated(t, gated)

	awaitSignal(t, gated.entered)

	ctx, cancel := context.WithCancel(t.Context())
	result := lookupAsync(ctx, binding)

	cancel()

	got := awaitLookup(t, result)
	require.ErrorIs(t, got.err, context.Canceled)
	require.ErrorIs(t, got.err, segmentstore.ErrNotConnected)
}

// After the first outcome nobody waits: a dial that failed once and is being tried again does not hold the lookups.
func TestLookupsDoNotWaitAfterTheFirstDialEnded(t *testing.T) {
	t.Parallel()

	gated := newGatedDial()
	binding := runGated(t, gated)

	awaitSignal(t, gated.entered)

	gated.release <- errDial

	// the retry is under way and blocked: the lookup answers at once
	awaitSignal(t, gated.entered)

	got := awaitLookup(t, lookupAsync(t.Context(), binding))
	require.ErrorIs(t, got.err, segmentstore.ErrNotConnected)

	gated.release <- nil

	require.Eventually(t, func() bool {
		return (<-lookupAsync(t.Context(), binding)).err == nil
	}, waitFor, tick, "the retry connects")
}

// BenchmarkLookupOnAConnectedStore pins the connected path: a bound lookup waits for nothing and allocates nothing
// that the wait for a first dial could add.
func BenchmarkLookupOnAConnectedStore(b *testing.B) {
	gated := newGatedDial()
	conns := segmentstore.NewConnections(parseDoc(b), &segmentstore.Options{Kinds: testKinds(b),
		RetryInterval: tick, Dialers: map[string]segmentstore.Dialer{connCache: gated.dial},
	})

	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	b.Cleanup(func() {
		cancel()
		<-done
	})

	binding, err := conns.Bind(
		connCache,
		segment.MissingNotMember,
		[]segmentruntime.BoundDefinition{{Name: segAudience}},
	)
	require.NoError(b, err)

	gated.release <- nil

	require.Eventually(b, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)

	lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}

	b.ReportAllocs()

	for b.Loop() {
		_ = binding.Provider.Contains(ctx, lookups)
	}
}

// fakeTimer is the timer of the wait for a first dial: each wait is announced, and the test ends it.
type fakeTimer struct {
	waits     chan chan time.Time
	durations chan time.Duration
}

func newFakeTimer() *fakeTimer {
	return &fakeTimer{waits: make(chan chan time.Time, 8), durations: make(chan time.Duration, 8)}
}

func (f *fakeTimer) after(d time.Duration) <-chan time.Time {
	tick := make(chan time.Time, 1)

	f.durations <- d

	f.waits <- tick

	return tick
}

// A first dial that outlasts the cap: the lookup that waited answers the store error at the cap, and the lookups
// that come while the same dial is still under way do not wait at all (no second wait is started).
func TestLookupStopsWaitingAtTheCapAndNobodyWaitsAfterIt(t *testing.T) {
	t.Parallel()

	gated := newGatedDial()
	timer := newFakeTimer()

	binding, start := gatedRig(t, gated, connCache, timer.after)
	start()

	awaitSignal(t, gated.entered)

	first := lookupAsync(t.Context(), binding)
	capWait := <-timer.waits

	capWait <- time.Time{}

	got := awaitLookup(t, first)
	require.ErrorIs(t, got.err, segmentstore.ErrNotConnected)
	assert.Equal(t, segment.Unknown, got.state)

	// the dial is still blocked: later lookups answer at once, without a timer of their own
	got = awaitLookup(t, lookupAsync(t.Context(), binding))
	require.ErrorIs(t, got.err, segmentstore.ErrNotConnected)
	assert.Empty(t, timer.waits, "nobody waits for this dial any more")
}

// A lookup that arrives before the loop has started waits for the dial like one that arrives during it.
func TestLookupBeforeTheLoopStartsWaitsForTheFirstDial(t *testing.T) {
	t.Parallel()

	gated := newGatedDial()
	timer := newFakeTimer()

	binding, start := gatedRig(t, gated, connCache, timer.after)

	result := lookupAsync(t.Context(), binding)

	<-timer.waits // the lookup waits, and the loop has not started

	start()
	awaitSignal(t, gated.entered)

	gated.release <- nil

	got := awaitLookup(t, result)
	require.NoError(t, got.err)
	assert.Equal(t, segment.Member, got.state)
}

// The wait for a first dial is bounded by the lookupTimeout of the connection and by nothing else: 10ms for a
// connection that sets it, the default 100ms for one that does not. A dial that outlasts it gives the store error at
// that bound, never later.
func TestFirstDialWaitIsTheLookupTimeoutOfTheConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		conn     string
		wantWait time.Duration
	}{
		{name: "10ms", conn: "quick", wantWait: 10 * time.Millisecond},
		{name: "50ms", conn: "tuned", wantWait: 50 * time.Millisecond},
		{name: "the default", conn: connCache, wantWait: 100 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gated := newGatedDial()
			timer := newFakeTimer()

			binding, start := gatedRig(t, gated, tt.conn, timer.after)
			start()
			awaitSignal(t, gated.entered)

			result := lookupAsync(t.Context(), binding)

			assert.Equal(t, tt.wantWait, <-timer.durations)

			(<-timer.waits) <- time.Time{}

			got := awaitLookup(t, result)
			require.ErrorIs(t, got.err, segmentstore.ErrNotConnected)
		})
	}
}

// A dialer that ignores its context cannot keep the first dial open for ever: the dial bound (timeouts.connect) gives
// the connection its first outcome, an error, and the connection stops being pending. The dialer is never called a
// second time while an earlier call has not returned, so a store that never answers holds one call, not one for each
// retry.
func TestConnectionsFirstDialIsBoundedByTheConnectTimeout(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(`version: 2
connections:
  slow: {type: valkey, addresses: ["127.0.0.1:1"], timeouts: {connect: 20ms}}
`), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	var (
		hung       = make(chan struct{})
		entered    = make(chan struct{}, 4)
		running    atomic.Int32
		overlaps   atomic.Int32
		dialerDone sync.WaitGroup
		logs       = &lockedBuffer{}
	)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{"slow": func(context.Context) (segmentstore.Handle, error) {
			dialerDone.Add(1)
			defer dialerDone.Done()

			if running.Add(1) > 1 {
				overlaps.Add(1)
			}

			defer running.Add(-1)

			select {
			case entered <- struct{}{}:
			default: // the test reads the first two calls only: a later retry must never block the dialer
			}

			<-hung

			return nil, errDial
		}},
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	// the loop ends, the dialer is let go, and the test waits for its call to return
	t.Cleanup(func() {
		cancel()
		<-done

		select {
		case <-hung:
		default:
			close(hung)
		}

		dialerDone.Wait()
	})

	_, err = conns.Bind("slow", segment.MissingNotMember, nil)
	require.NoError(t, err)
	awaitSignal(t, entered)

	require.Eventually(t, func() bool {
		return stateOf(conns, "slow") == stateError
	}, waitFor, tick)

	assert.False(t, conns.States()[0].FirstDialPending)

	// a call that outlives its bound is reported once, whatever the number of retries that found it running
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), stuckLine) }, waitFor, tick)

	// the call returns: the next retry calls the dialer again, and no two calls ever ran together
	close(hung)
	awaitSignal(t, entered)
	assert.Zero(t, overlaps.Load())
	assert.Equal(t, 1, strings.Count(logs.String(), stuckLine))
}

const stuckLine = "a segment store dial has not returned"

// lockedBuffer is a log destination that the test reads while the loop writes.
type lockedBuffer struct {
	buf strings.Builder
	mu  sync.Mutex
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	got, err := b.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// When the loop has ended nothing dials any more: a connection whose first dial never had an outcome stops being
// pending, so a readiness that waits for it cannot wait for ever. While the loop runs it is pending.
func TestConnectionsFirstDialIsNotPendingOnceTheLoopEnded(t *testing.T) {
	t.Parallel()

	gated := newGatedDial()
	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: tick, Dialers: map[string]segmentstore.Dialer{connCache: gated.dial},
	})

	_, err := conns.Bind(connCache, segment.MissingNotMember, nil)
	require.NoError(t, err)

	pending := func() bool {
		for _, state := range conns.States() {
			if state.Name == connCache {
				return state.FirstDialPending
			}
		}

		return false
	}

	// bound but no loop yet: the first dial is awaited
	assert.True(t, pending())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	awaitSignal(t, gated.entered)
	assert.True(t, pending())

	cancel()
	<-done

	assert.False(t, pending())
}

// The plan of a connection is built when the connections are described, with the secrets and the tracing providers of
// the options; a plan without a dialer is a connection that cannot be dialled, unless the options replace its dialer.
func TestNewConnections_Plan(t *testing.T) {
	t.Parallel()

	got := make(chan *segmentstore.Env, 3)
	providers := tracing.New(sdktrace.NewTracerProvider(), nil, nil)

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
		Kinds:   kindsOf(t, envKind{got: got}),
		Secrets: bootstrap.LoadOptions{LookupEnv: secretEnv},
		Tracing: &providers,
	})

	// the three redis connections of the file ask their kind for a plan, with the same environment
	for range 3 {
		env := <-got
		assert.True(t, env.Tracing.Enabled())

		password, found := env.Secrets.LookupEnv("SEGPASS")
		assert.True(t, found)
		assert.Equal(t, "secret", password)
	}

	_, err := conns.Bind(connCache, segment.MissingNotMember, nil)
	require.ErrorIs(t, err, segmentstore.ErrCannotServe, "the plan has no dialer")

	replaced := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
		Kinds: kindsOf(t, envKind{got: got}),
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) { return nil, errDial },
		},
	})

	_, err = replaced.Bind(connCache, segment.MissingNotMember, nil)
	require.NoError(t, err, "the options replace the dialer")
}

// Nil options are the zero options: no kind serves, and the connections are described.
func TestNewConnections_NilOptions(t *testing.T) {
	t.Parallel()

	conns := segmentstore.NewConnections(parseDoc(t), nil)

	_, err := conns.Bind(connCache, segment.MissingNotMember, nil)
	require.ErrorIs(t, err, segmentstore.ErrCannotServe)
	assert.Empty(t, conns.States())
}
