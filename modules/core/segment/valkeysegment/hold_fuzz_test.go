package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// slotsReply writes the reply of CLUSTER SLOTS for the ranges: each range is its first and last slot, the host and
// the port of its primary. The numbers are written as they are, whatever they are (a slot below zero or past the
// last, a backwards range, two ranges that share a slot) and a host is a bulk string of any bytes.
func slotsReply(shape uint8, firsts, lasts []int64, host string, port int64) string {
	switch shape % 4 {
	case 1:
		return ":1\r\n" // not an array
	case 2:
		return "-ERR no\r\n" // an error
	}

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(firsts)) + "\r\n")

	for i := range firsts {
		_, _ = out.WriteString("*3\r\n:" + strconv.FormatInt(firsts[i], 10) + "\r\n:" + strconv.FormatInt(lasts[i], 10))
		_, _ = out.WriteString("\r\n*4\r\n$" + strconv.Itoa(len(host)) + "\r\n" + host + "\r\n:" +
			strconv.FormatInt(port, 10) + "\r\n$2\r\nid\r\n*0\r\n")
	}

	return out.String()
}

// FuzzProvider_Init_ClusterSlotsReply holds the read of the reply of CLUSTER SLOTS (the table of the shards of the
// calls that wait for a reconnect) to its one rule that a caller can see: whatever the store answers (well formed
// RESP: a stream that is not RESP stops valkey-go itself), Init succeeds and the provider goes on answering lookups,
// with the table it could read or with none (every call then waits for a reconnect). The ranges are any numbers: out
// of the cluster, backwards, listed twice. The stub is a standalone node that the provider is told is a cluster, so
// that no refresh of the topology of valkey-go runs behind the test.
func FuzzProvider_Init_ClusterSlotsReply(f *testing.F) {
	f.Add(uint8(0), int64(0), int64(5460), int64(5461), int64(10922), "10.0.0.1", int64(6379))
	f.Add(uint8(0), int64(0), int64(16383), int64(0), int64(0), "h", int64(1))
	f.Add(uint8(0), int64(0), int64(16384), int64(1), int64(2), "h", int64(1))
	f.Add(uint8(0), int64(-5), int64(-1), int64(20), int64(10), "h", int64(1))
	f.Add(uint8(0), int64(0), int64(10), int64(10), int64(20), "", int64(-1))
	f.Add(uint8(0), int64(0), int64(math.MaxInt64), int64(0), int64(0), "h", int64(math.MaxInt64))
	f.Add(uint8(1), int64(0), int64(0), int64(0), int64(0), "", int64(0))
	f.Add(uint8(2), int64(0), int64(0), int64(0), int64(0), "", int64(0))
	f.Add(uint8(3), int64(0), int64(0), int64(0), int64(0), "h", int64(0))

	f.Fuzz(func(t *testing.T, shape uint8, first1, last1, first2, last2 int64, host string, port int64) {
		if len(host) > 1<<10 {
			t.Skip()
		}

		count := int(shape / 4 % 3) // none, one or two ranges
		reply := []byte(slotsReply(shape, []int64{first1, first2}[:count], []int64{last1, last2}[:count], host, port))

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

		prov, err := valkeysegment.New(
			&recorder{Client: client, mode: valkey.ClientModeCluster},
			&valkeysegment.Options{
				Timeout: 5 * time.Second, Segments: map[string]valkeysegment.SegmentOptions{"a": {Key: "seg:{a}"}},
				MissingKey: valkeysegment.MissingUnknown,
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
		)
		require.NoError(t, err)

		require.NoError(t, prov.Init(t.Context()), "a reply that is not read leaves no table: it never fails Init")

		lookups := []segment.Lookup{lk("a", idAlice)}
		require.NoError(t, prov.Contains(t.Context(), lookups))
		assert.Equal(t, segment.Member, lookups[0].State, "reply %q", strings.ToValidUTF8(string(reply), "?"))

		require.NoError(t, prov.Shutdown(context.Background()))
		client.Close()
	})
}
