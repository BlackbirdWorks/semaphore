package segmentstore_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// acceleratedKind is a kind whose connections have a cache in front of the store.
type acceleratedKind struct {
	fakeKind

	status segment.AcceleratorStatus
}

func (k *acceleratedKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{
		Dial:            func(context.Context) (segmentstore.Handle, error) { return nil, errDial },
		Accelerator:     func() segment.AcceleratorStatus { return k.status },
		MetaForUncached: k.status.Configured,
	}
}

// The state of the cache of a connection is in the state of the connection (it is what /info shows), and the binding
// of a connection whose store has a cache says so to the runtime.
func TestConnections_Accelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		status       segment.AcceleratorStatus
		wantMetaWork bool
	}{
		{
			name:         "a cache",
			status:       segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorOK, Requests: 3},
			wantMetaWork: true,
		},
		{name: "none configured", status: segment.AcceleratorStatus{}, wantMetaWork: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			kinds := kindsOf(t, &acceleratedKind{fakeKind{typ: bootstrap.TypeRedis}, tt.status})
			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: kinds})

			var cache *segmentstore.ConnectionState

			for _, state := range conns.States() {
				if state.Name == connCache {
					cache = &state
				}
			}

			require.NotNil(t, cache)
			require.NotNil(t, cache.Accelerator)
			assert.Equal(t, tt.status, *cache.Accelerator)

			binding, err := conns.Bind(
				connCache,
				segment.MissingNotMember,
				[]segmentruntime.BoundDefinition{{Name: segAudience}},
			)
			require.NoError(t, err)
			assert.Equal(t, tt.wantMetaWork, binding.MetaForUncached)
		})
	}
}

// A kind with no cache has no accelerator in its state.
func TestConnections_NoAccelerator(t *testing.T) {
	t.Parallel()

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) {
				return &fakeHandle{source: segmenttest.NewMemorySource(nil)}, nil
			},
		},
	})

	for _, state := range conns.States() {
		assert.Nil(t, state.Accelerator, state.Name)
	}
}
