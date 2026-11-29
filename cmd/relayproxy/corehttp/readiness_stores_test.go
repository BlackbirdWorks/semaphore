package corehttp_test

import (
	"net"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// holdingListener accepts connections and never answers: a store whose first dial does not end until the test ends.
func holdingListener(tb testing.TB) string {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	var (
		mu    sync.Mutex
		conns []net.Conn
		wg    sync.WaitGroup
	)

	wg.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			conns = append(conns, conn)
			mu.Unlock()
		}
	})

	tb.Cleanup(func() {
		_ = listener.Close()

		wg.Wait()

		mu.Lock()
		defer mu.Unlock()

		for _, conn := range conns {
			_ = conn.Close()
		}
	})

	return listener.Addr().String()
}

// The relay waits for the stores that the SERVED generation uses: a store that an earlier generation bound and the
// served one dropped, with its first dial still running, does not keep /readyz at 503.
func TestReadiness_WaitsOnlyForTheStoresOfTheServedGeneration(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{
		connections: "  audiences: {type: valkey, addresses: [\"" + holdingListener(t) + "\"], " +
			"forceSingleClient: true, timeouts: {connect: 1m}}\n",
		cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segDocGood)}
	rig.sets = []controlplane.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: controlplane.PlainKeys(tenantKey),
	}}

	rig.publish(t)
	rig.poll(t)

	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"waiting-for-segment-stores"}`)

	// the next generation no longer has a dynamic segment on the connection
	delete(rig.flags, dynFlagsObject)

	rig.segments = nil
	rig.sets = []controlplane.FlagSet{
		{Name: setName, Sources: []string{flagsObject}, APIKeys: controlplane.PlainKeys(tenantKey)},
	}

	rig.publish(t)
	rig.poll(t)

	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	// the first dial is still running: the connection is shown, not waited for
	stores := rig.core.Status().Segments.Stores
	require.Len(t, stores, 1)
	assert.Equal(t, "connecting", stores[0].State)
}
