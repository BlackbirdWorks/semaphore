//go:build docker

package valkeyexporter_test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// txClient is a client that sees each transaction (MULTI to EXEC) of a pipeline and may lose one of them: the
// transaction numbered lose (counted from zero over the life of the client) is applied by the server when applied is
// set, and its answer is replaced by the failure of a dead context, as after a connection that broke.
type txClient struct {
	valkey.Client

	sizes   []int
	lose    int
	mu      sync.Mutex
	applied bool
}

func (c *txClient) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	groups := splitTransactions(multi)
	out := make([]valkey.ValkeyResult, 0, len(multi))

	for _, group := range groups {
		if len(group) == 2 {
			// the probe: MULTI and DISCARD
			out = append(out, c.Client.DoMulti(ctx, group...)...)

			continue
		}

		c.mu.Lock()
		number := len(c.sizes)
		c.sizes = append(c.sizes, len(group)-2)
		c.mu.Unlock()

		if number != c.lose {
			out = append(out, c.Client.DoMulti(ctx, group...)...)

			continue
		}

		dead, cancel := context.WithCancel(ctx)
		cancel()

		if c.applied {
			c.Client.DoMulti(ctx, group...)
		}

		out = append(out, c.Client.DoMulti(dead, group...)...)
	}

	return out
}

func splitTransactions(multi []valkey.Completed) [][]valkey.Completed {
	var (
		out   [][]valkey.Completed
		start int
	)

	for i, cmd := range multi {
		if cmd.Commands()[0] == "EXEC" || cmd.Commands()[0] == "DISCARD" {
			out = append(out, multi[start:i+1])
			start = i + 1
		}
	}

	return out
}

func startedExporter(
	t *testing.T,
	srv *segmenttest.Server,
	wrap func(valkey.Client) valkey.Client,
) *valkeyexporter.Exporter {
	t.Helper()

	exp := &valkeyexporter.Exporter{
		Dial: func() (valkey.Client, error) {
			client, err := valkey.NewClient(srv.ValkeyOption())
			if err != nil {
				return nil, fmt.Errorf("client: %w", err)
			}

			return wrap(client), nil
		},
		KeyPrefix: "u", HourlyRetention: hourlyDefault, Now: now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	return exp
}

func tenThousand(used time.Time, from, to int) []exporter.ExportableEvent {
	out := make([]exporter.ExportableEvent, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, usage("s", "flag-"+strconv.Itoa(i), int64(i%5+1), used))
	}

	return out
}

func hourCounts(t *testing.T, srv *segmenttest.Server, used time.Time) map[string]int64 {
	t.Helper()

	reader, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	defer reader.Close()

	counts, err := reader.Do(t.Context(), reader.B().Hgetall().Key(hourKey("u", "s", used.Format(hourText))).Build()).
		AsIntMap()
	require.NoError(t, err)

	return counts
}

func wantHour(from, to int) map[string]int64 {
	out := make(map[string]int64, to-from)
	for i := from; i < to; i++ {
		out["flag-"+strconv.Itoa(i)] = int64(i%5 + 1)
	}

	return out
}

// TestExporter_Export_RealServerChunks: 10,000 flags are 20 transactions, none above 500 flags (at most 1,010
// commands), and every count is on the server once; and a transaction whose answer is lost (applied or not) is
// counted once after the repeat.
func TestExporter_Export_RealServerChunks(t *testing.T) {
	t.Parallel()

	const flags = 10_000

	tests := []struct {
		name      string
		lose      int
		applied   bool
		wantSizes int
	}{
		{name: "no loss", lose: -1, wantSizes: 20},
		{name: "answer of chunk 3 lost, the write landed", lose: 3, applied: true, wantSizes: 20},
		{name: "chunk 3 failed, nothing landed: it is sent again", lose: 3, wantSizes: 21},
		{name: "answer of the last chunk lost, the write landed", lose: 19, applied: true, wantSizes: 20},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

			var wrapped *txClient

			exp := startedExporter(t, srv, func(c valkey.Client) valkey.Client {
				wrapped = &txClient{Client: c, lose: tt.lose, applied: tt.applied}

				return wrapped
			})

			used := now().Add(-time.Minute)

			require.NoError(t, exp.Export(t.Context(), tenThousand(used, 0, flags)))

			wrapped.mu.Lock()
			defer wrapped.mu.Unlock()

			assert.Len(t, wrapped.sizes, tt.wantSizes)
			assert.LessOrEqual(t, slicesMax(wrapped.sizes), 2*kvusage.FlagsPerTransaction+10, "largest transaction")
			assert.Equal(t, wantHour(0, flags), hourCounts(t, srv, used), "every flag once")
			assert.Zero(t, exp.Dropped())
		})
	}
}

func slicesMax(values []int) int {
	most := 0
	for _, v := range values {
		most = max(most, v)
	}

	return most
}

// TestExporter_Export_RealServerReadOnly: a server that turns into a replica after the exporter connected refuses the
// writes with READONLY: the exporter enters the read-only state, sends one transaction in the next flush, and leaves
// the state with the first write that the server accepts, with every flag counted once.
func TestExporter_Export_RealServerReadOnly(t *testing.T) {
	t.Parallel()

	const flags = 1_200

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	var wrapped *txClient

	exp := startedExporter(t, srv, func(c valkey.Client) valkey.Client {
		wrapped = &txClient{Client: c, lose: -1}

		return wrapped
	})

	admin, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(admin.Close)

	used := now().Add(-time.Minute)
	warm := tenThousand(used, flags, flags+1)

	require.NoError(t, exp.Export(t.Context(), warm), "the exporter connects to a primary")
	require.NoError(t, admin.Do(t.Context(), admin.B().Replicaof().Host("127.0.0.1").Port(1).Build()).Error())

	events := tenThousand(used, 0, flags)

	wrapped.mu.Lock()
	wrapped.sizes = nil
	wrapped.mu.Unlock()

	require.ErrorIs(t, exp.Export(t.Context(), events), valkeyexporter.ErrBatch)
	assert.True(t, exp.ReadOnly())

	wrapped.mu.Lock()
	assert.Len(t, wrapped.sizes, 3, "one trip of the three chunks, no second trip and no repeat")
	wrapped.mu.Unlock()

	require.NoError(t, admin.Do(t.Context(), admin.B().Replicaof().No().One().Build()).Error())

	require.NoError(t, exp.Export(t.Context(), events))
	assert.False(t, exp.ReadOnly())
	assert.Equal(t, wantHour(0, flags+1), hourCounts(t, srv, used))
}

// TestExporter_Export_RealServerReplicaAtStart: a server that is a replica when the exporter connects is suspected by
// ROLE before any write: the first flush sends one transaction (not three), which READONLY refuses, so the exporter
// is read-only, and nothing is written. When the server becomes a primary the next flush counts every flag once.
func TestExporter_Export_RealServerReplicaAtStart(t *testing.T) {
	t.Parallel()

	const flags = 1_200

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	var wrapped *txClient

	exp := startedExporter(t, srv, func(c valkey.Client) valkey.Client {
		wrapped = &txClient{Client: c, lose: -1}

		return wrapped
	})

	admin, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(admin.Close)

	require.NoError(t, admin.Do(t.Context(), admin.B().Replicaof().Host("127.0.0.1").Port(1).Build()).Error())

	used := now().Add(-time.Minute)
	events := tenThousand(used, 0, flags)

	require.ErrorIs(t, exp.Export(t.Context(), events), valkeyexporter.ErrBatch)
	assert.True(t, exp.ReadOnly())

	wrapped.mu.Lock()
	assert.Len(t, wrapped.sizes, 1, "the role was known: one transaction asks, the others wait")
	wrapped.mu.Unlock()

	require.NoError(t, admin.Do(t.Context(), admin.B().Replicaof().No().One().Build()).Error())

	require.NoError(t, exp.Export(t.Context(), events))
	assert.False(t, exp.ReadOnly())
	assert.Equal(t, wantHour(0, flags), hourCounts(t, srv, used))
}
