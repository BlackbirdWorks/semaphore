package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// FuzzProvider_Init_ClusterSlotsReply holds the read of the reply of CLUSTER SLOTS (the table of the shards of the calls
// that wait for a reconnect) to its one rule that a caller can see: whatever the store answers, Init succeeds and
// the provider goes on answering lookups, with the table it could read or with none (every call then waits for a
// reconnect). The reply is written as bytes: a store that answers it with anything, torn, nested or numbers
// out of range, is read whole or not at all and never panics. The stub is a standalone node that the provider is told
// is a cluster, so that no refresh of the topology of valkey-go runs behind the test.
func FuzzProvider_Init_ClusterSlotsReply(f *testing.F) {
	for _, seed := range []string{
		slotsOfRig(shardCount) + "",
		"*0\r\n", "*1\r\n*0\r\n", ":1\r\n", "-ERR no\r\n", "$-1\r\n", "*-1\r\n", "+OK\r\n",
		"*1\r\n*3\r\n:0\r\n:16383\r\n*4\r\n$1\r\nh\r\n:6379\r\n$2\r\nid\r\n*0\r\n",
		"*1\r\n*3\r\n:0\r\n:16384\r\n*4\r\n$1\r\nh\r\n:6379\r\n$2\r\nid\r\n*0\r\n",
		"*2\r\n*3\r\n:0\r\n:10\r\n*2\r\n$1\r\nh\r\n:1\r\n*3\r\n:10\r\n:20\r\n*2\r\n$1\r\nh\r\n:1\r\n",
		"*1\r\n*3\r\n:-5\r\n:-1\r\n*2\r\n$1\r\nh\r\n:1\r\n", "*1\r\n*3\r\n:20\r\n:10\r\n*2\r\n$1\r\nh\r\n:1\r\n",
		"*1\r\n*3\r\n:0\r\n:9223372036854775807\r\n*2\r\n$1\r\nh\r\n:1\r\n",
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, reply []byte) {
		if len(reply) == 0 || len(reply) > 1<<15 {
			t.Skip()
		}

		srv := newInMemoryStubServer(t)
		srv.mu.Lock()
		srv.slots = string(reply)
		srv.mu.Unlock()
		srv.setMembers("seg:{a}", idAlice)

		client, err := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{"10.0.0.1:6379"}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			PipelineMultiplex: -1,
			DialCtxFn: func(ctx context.Context, _ string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
				return srv.dialInMemory(ctx)
			},
		})
		require.NoError(t, err)

		prov, err := valkeysegment.New(&recorder{Client: client, mode: valkey.ClientModeCluster}, &valkeysegment.Options{
			Timeout: 5 * time.Second, Segments: map[string]valkeysegment.SegmentOptions{"a": {Key: "seg:{a}"}},
			MissingKey: valkeysegment.MissingUnknown,
		})
		require.NoError(t, err)

		require.NoError(t, prov.Init(t.Context()), "a reply that is not read leaves no table: it never fails Init")

		lookups := []segment.Lookup{lk("a", idAlice)}
		require.NoError(t, prov.Contains(t.Context(), lookups))
		assert.Equal(t, segment.Member, lookups[0].State, "reply %q", strings.ToValidUTF8(string(reply), "?"))

		require.NoError(t, prov.Shutdown(context.Background()))
		client.Close()
	})
}
