package segmentstore_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

var errInit = errors.New("the table cannot be read")

// initingProvider is the provider of a store that checks itself at the start.
type initingProvider struct {
	*segmenttest.MemorySource

	err   error
	calls atomic.Int32
}

func (p *initingProvider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Initializer: p}
}

func (p *initingProvider) Init(context.Context) error {
	p.calls.Add(1)

	return p.err
}

// initHandle binds the provider that checks itself, or the plain one.
type initHandle struct {
	inner *fakeHandle
	prov  *initingProvider
	// bare binds a store that serves snapshots only: it has no provider of lookups.
	bare bool
}

func (h *initHandle) Close() error { return h.inner.Close() }

func (h *initHandle) Bind(
	missing segment.MissingKey, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	binding, err := h.inner.Bind(missing, defs)
	if err != nil {
		return nil, err
	}

	if h.prov != nil {
		binding.Provider = h.prov
	}

	if h.bare {
		binding.Provider = nil
	}

	return binding, nil
}

// The binding that Connections hands out forwards the Init of the store behind it (the start-up probe of a store: its
// commands, its table), so the relay runs it once off the request path; a connection that is not up yet answers at
// once, and a store with no Init has nothing to check.
func TestConnectionsBind_Init(t *testing.T) {
	t.Parallel()

	tests := []struct {
		initErr   error
		wantErr   error
		name      string
		wantCalls int32
		plain     bool
		bare      bool
		notYet    bool
	}{
		{name: "the store checks itself", wantCalls: 1},
		{name: "the check fails", initErr: errInit, wantErr: errInit, wantCalls: 1},
		{name: "the store has no check", plain: true},
		{name: "a store with no provider of lookups", bare: true},
		{name: "not connected: no call", notYet: true, wantErr: segmentstore.ErrNotConnected},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})
			prov := &initingProvider{MemorySource: source, err: tt.initErr}
			handle := &initHandle{inner: &fakeHandle{source: source}}

			handle.bare = tt.bare

			if !tt.plain {
				handle.prov = prov
			}

			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
				Kinds: testKinds(t), RetryInterval: tick,
				Dialers: map[string]segmentstore.Dialer{
					connCache: func(context.Context) (segmentstore.Handle, error) { return handle, nil },
				},
			})

			binding, err := conns.Bind(connCache, segment.MissingNotMember, nil)
			require.NoError(t, err)

			init := binding.Provider.Capabilities().Initializer
			require.NotNil(t, init, "the binding forwards Init")

			if tt.notYet {
				require.ErrorIs(t, init.Init(t.Context()), tt.wantErr)
				assert.Zero(t, prov.calls.Load())

				return
			}

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})

			go func() {
				defer close(done)

				conns.Run(ctx)
			}()

			require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)

			err = init.Init(t.Context())
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantCalls, prov.calls.Load())

			cancel()
			<-done
		})
	}
}
