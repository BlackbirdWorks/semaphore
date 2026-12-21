package valkeystore_test

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// turnProxy is a TCP proxy in front of a server that counts the turns of the clients: one turn is data from the client
// that follows data from the server (or the start of the connection), so a pipeline that is sent in one write is one
// turn, whatever the number of commands in it.
type turnProxy struct {
	ln    net.Listener
	turns atomic.Int64
}

// startTurnProxy listens on a free port and forwards every connection to target.
func startTurnProxy(t *testing.T, target string) *turnProxy {
	t.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	proxy := &turnProxy{ln: listener}

	var wg sync.WaitGroup

	t.Cleanup(func() {
		require.NoError(t, listener.Close())
		wg.Wait()
	})

	wg.Go(func() {
		for {
			client, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			wg.Go(func() { proxy.serve(t, client, target) })
		}
	})

	return proxy
}

// address is where the clients connect to.
func (p *turnProxy) address() string { return p.ln.Addr().String() }

// serve copies both ways between a client and the target and counts the turns of the client.
func (p *turnProxy) serve(t *testing.T, client net.Conn, target string) {
	t.Helper()

	var dialer net.Dialer

	server, err := dialer.DialContext(t.Context(), "tcp", target)
	if err != nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = client.Close()

		return
	}

	var serverSpoke atomic.Bool

	serverSpoke.Store(true)

	var pair sync.WaitGroup

	pair.Go(func() {
		pump(client, server, func() {
			if serverSpoke.Swap(false) {
				p.turns.Add(1)
			}
		})
	})
	pair.Go(func() { pump(server, client, func() { serverSpoke.Store(true) }) })

	pair.Wait()
}

// pump copies from the source connection to the destination, calls seen for each chunk, and closes the destination at
// the end.
func pump(source, dest net.Conn, seen func()) {
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = dest.Close() }()

	buf := make([]byte, 64*1024)

	for {
		count, readErr := source.Read(buf)
		if count > 0 {
			seen()

			_, writeErr := dest.Write(buf[:count])
			if writeErr != nil {
				return
			}
		}

		if readErr != nil {
			return
		}
	}
}

// The turns of a client for a page do not grow with the number of keys: the connection (its handshake), the scan, one
// pipeline of lengths and one pipeline of values are a few turns, the same for one key as for a thousand. Before the
// keys were read in batches a page of a thousand keys took two thousand turns more.
func TestValkeyStore_List_TurnsDoNotGrowWithTheKeys(t *testing.T) {
	t.Parallel()

	const bound = 10 // handshake, scan, lengths, values, and the turns of a client that sets up more than one connection

	tests := []struct {
		name string
		keys int
	}{
		{name: "one key", keys: 1},
		{name: "forty keys", keys: 40},
		{name: "a full page of a thousand keys", keys: 1000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)

			for i := range tt.keys {
				stub.Put(prefixSets+pad(i)+".yaml", "x: "+pad(i)+"\n")
			}

			proxy := startTurnProxy(t, stub.Address())
			store := storeOn(t, proxy.address(), nil, nil)

			request := objectstore.ListRequest{Prefix: prefixSets, Limit: objectstore.MaxPage}

			page, err := store.List(t.Context(), request)
			require.NoError(t, err)
			require.Len(t, page.Entries, tt.keys)

			t.Logf("keys=%d turns=%d", tt.keys, proxy.turns.Load())
			assert.LessOrEqual(t, proxy.turns.Load(), int64(bound))
			assert.Positive(t, proxy.turns.Load())
		})
	}
}
