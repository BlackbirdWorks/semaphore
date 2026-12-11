package segmentstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

var errMeta = errors.New("the metadata cannot be read")

// metaStub reads the metadata of one segment.
type metaStub struct {
	err  error
	seen int
}

func (m *metaStub) RefreshMeta(context.Context) error {
	m.seen++

	return m.err
}

func (*metaStub) MetaOf(name string) (segment.SDKMeta, bool) {
	return segment.SDKMeta{Version: 7}, name == segAudience
}

// metaKind is a kind that reads the metadata of the segment writer.
type metaKind struct{ fakeKind }

func (metaKind) Capabilities() segment.StoreCapabilities {
	caps := fakeKind{}.Capabilities()
	caps.Meta = (*metaStub)(nil)

	return caps
}

// metaHandle binds the segments of a connection with, or without, the reader of the metadata.
type metaHandle struct {
	inner  *fakeHandle
	stub   *metaStub
	noMeta bool
}

func (h *metaHandle) Close() error { return h.inner.Close() }

func (h *metaHandle) Bind(
	missing segment.MissingKey, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	binding, err := h.inner.Bind(missing, defs)
	if err != nil {
		return nil, err
	}

	if !h.noMeta {
		binding.Meta = h.stub
	}

	return binding, nil
}

// The binding of a connection whose kind reads the metadata hands the calls to the store, and one whose store has no
// reader (or is not connected) reads none.
func TestConnectionsBind_Meta(t *testing.T) {
	t.Parallel()

	tests := []struct {
		stub        *metaStub
		wantErr     error
		name        string
		wantVersion int64
		wantSeen    int
		wantFound   bool
		noMeta      bool
		notYet      bool
	}{
		{name: "the store reads it", stub: &metaStub{}, wantFound: true, wantVersion: 7, wantSeen: 1},
		{
			name: "the store fails", stub: &metaStub{err: errMeta}, wantErr: errMeta, wantFound: true, wantVersion: 7,
			wantSeen: 1,
		},
		{name: "the store has no reader", stub: &metaStub{}, noMeta: true},
		{name: "not connected", stub: &metaStub{}, notYet: true, wantErr: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handle := &metaHandle{inner: &fakeHandle{}, stub: tt.stub, noMeta: tt.noMeta}
			handle.inner.source = segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})

			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
				Kinds: kindsOf(t, metaKind{fakeKind{typ: kindRedis}}, fakeKind{typ: kindValkey}), RetryInterval: tick,
				Dialers: map[string]segmentstore.Dialer{
					connCache: func(context.Context) (segmentstore.Handle, error) { return handle, nil },
				},
			})

			binding, err := conns.Bind(connCache, segment.MissingNotMember, nil)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.notYet {
				cancel() // the connection is never dialled: the wait for it ends with the context
				require.NotNil(t, binding.Meta)
				require.ErrorIs(t, binding.Meta.RefreshMeta(ctx), tt.wantErr)

				_, found := binding.Meta.MetaOf(segAudience)
				assert.False(t, found)

				return
			}

			done := make(chan struct{})

			go func() {
				defer close(done)

				conns.Run(ctx)
			}()

			require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)

			if tt.noMeta {
				require.NotNil(t, binding.Meta, "the kind says it reads the metadata")
				require.NoError(t, binding.Meta.RefreshMeta(t.Context()), "a store with no reader reads nothing")

				_, found := binding.Meta.MetaOf(segAudience)
				assert.False(t, found)
			} else {
				err = binding.Meta.RefreshMeta(t.Context())
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.NoError(t, err)
				}

				meta, found := binding.Meta.MetaOf(segAudience)
				assert.Equal(t, tt.wantFound, found)
				assert.Equal(t, tt.wantVersion, meta.Version)
				assert.Equal(t, tt.wantSeen, tt.stub.seen)
			}

			cancel()

			select {
			case <-done:
			case <-time.After(waitFor):
				require.FailNow(t, "the loop did not stop")
			}

			require.NoError(t, conns.Shutdown(t.Context()))
		})
	}
}

// layoutKind is a kind whose lookup segments are keys when the definition names no layout.
type layoutKind struct{ fakeKind }

func (layoutKind) Capabilities() segment.StoreCapabilities {
	caps := fakeKind{}.Capabilities()
	caps.LookupLayout = segment.LayoutKeys

	return caps
}

// The binding tells the layout that the kind gives a lookup definition with no layout, whether or not the store is
// connected yet.
func TestConnectionsBind_LookupLayout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		kind segmentstore.Kind
		name string
		want segment.Layout
	}{
		{name: "a kind that says keys", kind: layoutKind{fakeKind{typ: kindRedis}}, want: segment.LayoutKeys},
		{name: "a kind that says nothing", kind: fakeKind{typ: kindRedis}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
				Kinds: kindsOf(t, tt.kind, fakeKind{typ: kindValkey}), RetryInterval: tick,
			})

			binding, err := conns.Bind(connCache, segment.MissingNotMember, nil)
			require.NoError(t, err)

			assert.Equal(t, tt.want, binding.LookupLayout)
		})
	}
}
