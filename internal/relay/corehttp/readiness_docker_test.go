//go:build docker

package corehttp_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// gateProxy is a TCP forwarder in front of a store whose connections are held, with the listener open from the start,
// until the test closes the gate: the first dial of the relay then takes the time the test decides.
type gateProxy struct {
	listener net.Listener
	gate     chan struct{}
	stop     chan struct{}
	target   string
	wg       sync.WaitGroup
}

func newGateProxy(tb testing.TB, target string) *gateProxy {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	proxy := &gateProxy{listener: listener, gate: make(chan struct{}), stop: make(chan struct{}), target: target}

	proxy.wg.Go(proxy.accept)
	tb.Cleanup(func() {
		close(proxy.stop)

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		proxy.wg.Wait()
	})

	return proxy
}

func (p *gateProxy) address() string { return p.listener.Addr().String() }

// open lets the held connections, and the next ones, through.
func (p *gateProxy) open() { close(p.gate) }

func (p *gateProxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}

		p.wg.Go(func() { p.forward(client) })
	}
}

func (p *gateProxy) forward(client net.Conn) {
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = client.Close() }() // the proxy stop or the peer may have closed it first

	// the connection is held until the gate opens, or until the test ends
	select {
	case <-p.gate:
	case <-p.stop:
		return
	}

	upstream, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.target)
	if err != nil {
		return
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = upstream.Close() }() // the proxy stop or the peer may have closed it first

	done := make(chan struct{}, 2)

	go func() {
		//nolint:errcheck // best-effort proxy copy in test helper
		_, _ = io.Copy(upstream, client)

		done <- struct{}{}
	}()

	go func() {
		//nolint:errcheck // best-effort proxy copy in test helper
		_, _ = io.Copy(client, upstream)

		done <- struct{}{}
	}()

	select {
	case <-done:
	case <-p.stop:
	}
}

// awaitReady waits until /readyz answers 200 with the serving body: the first dial of a store that the generation
// needs may still be running when the generation is applied (a dial that fails ends at its connect timeout).
func (rig *v2) awaitReady(tb testing.TB) {
	tb.Helper()

	require.Eventually(tb, func() bool {
		code, _ := rig.probe(tb, "/readyz")

		return code == http.StatusOK
	}, eventually, poll)

	rig.wantProbe(tb, "/readyz", http.StatusOK, bodyServing)
}

// A relay whose store dials slower than its lookupTimeout is not ready until the first dial has an outcome, and once
// it answers /readyz 200 the first requests get no STORE_ERROR.
func TestE2E_ReadyzWaitsForTheFirstDialOfTheSegmentStore(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	store.add(t, "aud", "alice")

	proxy := newGateProxy(t, store.address)

	rig := newV2With(t, &v2Options{
		connections: "  audiences: {type: valkey, addresses: [\"" + proxy.address() + "\"], forceSingleClient: true, " +
			// 250ms, not 10ms: a 10ms lookup against a container exceeded its bound on CI (the latency of the lookup, not
			// the dial), so the 503 until the gate opens is what proves the gating
			"lookupTimeout: 250ms, timeouts: {connect: 20s}}\n",
		extra: resolverSection, cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(valkeySegDoc)}
	rig.sets = valkeyRigSets()

	rig.publish(t)
	rig.poll(t)

	// the generation is applied and the first dial is held
	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"waiting-for-segment-stores"}`)
	rig.wantProbe(t, "/startupz", http.StatusOK, `{"ready":true}`)
	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)

	proxy.open()

	rig.awaitReady(t)

	for i := range 50 {
		got := evalOFREP(t, rig, "dyn-flag", fmt.Sprintf("user-%d", i))
		assert.NotEqual(t, "STORE_ERROR", got.Metadata[flagruntime.MetadataSegmentStatus], "request %d", i)
		assert.False(t, isStoreError(got), "request %d", i)
	}

	assert.True(t, isMember(evalOFREP(t, rig, "dyn-flag", "alice")))
}

// A store that never answers (the proxy holds the connection and is never opened) does not keep the relay out of
// rotation for ever, and does not break the evaluations. With segments.waitForStores on, /readyz is 503 with the reason
// until the dial ends at timeouts.connect, then 200; with it off, /readyz is 200 at once. Either way a flag that uses
// the segment answers by the failure policy: not a member, with the store status in the metadata, and no 5xx.
func TestE2E_ReadyzWithAStoreThatNeverAnswers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		extra     string
		wantBody  string
		wantFirst int
	}{
		{
			name: "wait on", extra: resolverSection, wantFirst: http.StatusServiceUnavailable,
			wantBody: `{"ready":false,"reason":"waiting-for-segment-stores"}`,
		},
		{
			name:      "wait off",
			extra:     strings.Replace(resolverSection, "segments:\n", "segments:\n  waitForStores: false\n", 1),
			wantFirst: http.StatusOK,
			wantBody:  bodyServing,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := startValkey(t)
			store.add(t, "aud", "alice")

			proxy := newGateProxy(t, store.address)

			rig := newV2With(t, &v2Options{
				connections: "  audiences: {type: valkey, addresses: [\"" + proxy.address() + "\"], " +
					"forceSingleClient: true, lookupTimeout: 250ms, timeouts: {connect: 3s}}\n",
				extra: tt.extra, cold: true,
			})
			rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
			rig.segments = map[string][]byte{segObjectName: []byte(valkeySegDoc)}
			rig.sets = valkeyRigSets()

			rig.publish(t)
			rig.poll(t)

			rig.wantProbe(t, "/readyz", tt.wantFirst, tt.wantBody)

			// the evaluation answers by the failure policy whether or not the store was reached: the lookup waits at
			// most its lookupTimeout for the dial that is held, then the segment is not a member
			got := evalOFREP(t, rig, "dyn-flag", "alice")
			assert.False(t, got.Value)
			assert.Equal(t, "STORE_ERROR", got.Metadata[flagruntime.MetadataSegmentStatus])
			assert.Equal(t, "core", got.Metadata["team"])

			// the dial ends at its bound: the relay is ready (it was already, with the wait off)
			rig.awaitReady(t)

			got = evalOFREP(t, rig, "dyn-flag", "alice")
			assert.False(t, got.Value)
			assert.Equal(t, "STORE_ERROR", got.Metadata[flagruntime.MetadataSegmentStatus])
		})
	}
}
