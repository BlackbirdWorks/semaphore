package segmentstore_test

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// capProvider is a provider of a store that has every optional ability: an existence check, an atomic one, a cache.
type capProvider struct {
	*segmenttest.MemorySource

	needs   atomic.Bool
	checks  atomic.Int32
	atomicV bool
}

// capHandle binds a [capProvider]. The first Bind waits for gate when it is set, so that callers can pile up.
type capHandle struct {
	provider *capProvider
	gate     chan struct{}
	binds    atomic.Int32
}

// reconnectingKind is a kind whose connections count their own reconnects.
type reconnectingKind struct {
	fakeKind

	counts segment.Reconnects
}

// snapshotHandle binds a store that serves snapshots only: a binding with a source and no provider of lookups.
type snapshotHandle struct{}

func (p *capProvider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: p.MemorySource, Atomic: p, Accelerator: p}
}

func (p *capProvider) AtomicExistence() bool { return p.atomicV }

func (p *capProvider) NeedsAcceleratorCheck() bool { return p.needs.Load() }

func (p *capProvider) CheckAccelerator(context.Context) string {
	p.checks.Add(1)

	return segment.AcceleratorOK
}

func (h *capHandle) Bind([]segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	if h.binds.Add(1) == 1 && h.gate != nil {
		<-h.gate
	}

	return &segmentruntime.Binding{Provider: h.provider}, nil
}

func (*capHandle) Close() error { return nil }

func runConnections(t *testing.T, conns *segmentstore.Connections) {
	t.Helper()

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

	require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)
}

// The binding of a connection forwards the optional abilities of the store behind it: the existence check, the
// atomic existence, and (for a connection with a cache in front of the store) the accelerator check. Without them the
// relay never confirms a missing segment, never reads a segment as atomic and never checks the cache of the store.
func TestConnections_BindingForwardsCapabilities(t *testing.T) {
	t.Parallel()

	provider := &capProvider{
		MemorySource: segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}}),
		atomicV:      true,
	}
	handle := &capHandle{provider: provider}
	status := segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorOK}
	kinds := kindsOf(t, &acceleratedKind{fakeKind{typ: "redis"}, status})
	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
		Kinds:         kinds,
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) { return handle, nil },
		},
	})

	binding, err := conns.Bind(connCache, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	caps := binding.Provider.Capabilities()
	assert.NotNil(t, caps.Accelerator, "the cache is known from the plan, before the client is up")
	assert.False(t, segment.HasAtomicExistence(binding.Provider), "nothing is bound yet")

	runConnections(t, conns)

	lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}
	require.NoError(t, binding.Provider.Contains(t.Context(), lookups))

	caps = binding.Provider.Capabilities()
	require.NotNil(t, caps.Existencer)
	require.NotNil(t, caps.Atomic)
	require.NotNil(t, caps.Accelerator)
	assert.True(t, segment.HasAtomicExistence(binding.Provider))

	states, err := caps.Existencer.Exists(t.Context(), []string{segAudience, "missing"})
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, states)

	assert.False(t, caps.Accelerator.NeedsAcceleratorCheck())
	provider.needs.Store(true)
	assert.True(t, caps.Accelerator.NeedsAcceleratorCheck())
	assert.Equal(t, segment.AcceleratorOK, caps.Accelerator.CheckAccelerator(t.Context()))
	assert.Equal(t, int32(1), provider.checks.Load())
}

// A connection with no cache in front of its store has no accelerator check: the runtime would poll for nothing.
func TestConnections_BindingHasNoAcceleratorWithoutCache(t *testing.T) {
	t.Parallel()

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t)})

	binding, err := conns.Bind(connCache, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)
	assert.Nil(t, binding.Provider.Capabilities().Accelerator)
}

// Callers that arrive together on a connection that is up bind the client once: no provider is built and discarded.
func TestConnections_BindingBindsOnce(t *testing.T) {
	t.Parallel()

	const callers = 16

	provider := &capProvider{MemorySource: segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})}
	handle := &capHandle{provider: provider, gate: make(chan struct{})}
	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
		Kinds:         testKinds(t),
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) { return handle, nil },
		},
	})

	binding, err := conns.Bind(connCache, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	runConnections(t, conns)

	var wg sync.WaitGroup

	for range callers {
		wg.Go(func() {
			lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}}
			assert.NoError(t, binding.Provider.Contains(t.Context(), lookups))
		})
	}

	require.Eventually(t, func() bool { return handle.binds.Load() >= 1 }, waitFor, tick)

	for range 200 { // let the other callers reach the bind
		runtime.Gosched()
	}

	close(handle.gate)
	wg.Wait()

	assert.Equal(t, int32(1), handle.binds.Load())
}

func (snapshotHandle) Bind([]segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Source: segmenttest.NewMemorySource(nil)}, nil
}

func (snapshotHandle) Close() error { return nil }

// A store that serves snapshots only (MongoDB) has no provider behind its binding: once it is bound, the health of the
// connection is read without a panic, and the store is ready.
func TestConnections_HealthOfASnapshotOnlyBinding(t *testing.T) {
	t.Parallel()

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
		Kinds:         testKinds(t),
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) { return snapshotHandle{}, nil },
		},
	})

	binding, err := conns.Bind(connCache, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	runConnections(t, conns)
	require.NoError(t, binding.Provider.Capabilities().Initializer.Init(t.Context()), "binds the store")

	var health segment.Health

	require.NotPanics(t, func() { health = binding.Provider.Capabilities().Health.Health() })
	assert.True(t, health.Ready)
}

func (k *reconnectingKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{
		Dial:       func(context.Context) (segmentstore.Handle, error) { return nil, errDial },
		Reconnects: func() segment.Reconnects { return k.counts },
	}
}

// A binding that is not bound yet reports the counts of its connection: a new generation of the flags makes a new
// binding, and its counts must not read as started again.
func TestConnections_BindingReconnects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want segment.Reconnects
	}{
		{name: "a connection that has reopened nothing"},
		{
			name: "the counts of the connection before the binding is bound",
			want: segment.Reconnects{Started: 3, Succeeded: 2, Failed: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			kinds := kindsOf(t, &reconnectingKind{typ: bootstrap.TypeRedis, counts: tt.want})
			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: kinds})

			binding, err := conns.Bind(connCache, []segmentruntime.BoundDefinition{{Name: segAudience}})
			require.NoError(t, err)

			reporter := binding.Provider.Capabilities().Reconnect
			require.NotNil(t, reporter)
			assert.Equal(t, tt.want, reporter.Reconnects())
		})
	}
}
