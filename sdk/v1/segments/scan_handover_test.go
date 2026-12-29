package segments_test

import (
	"context"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

// handOverAlways is more hand-overs than the reads of one call meet.
const handOverAlways = 100

// writerOfStub returns a writer of one segment of the layout over a client of srv.
type writerOfStub func(t *testing.T, srv *admintest.Stub, def *segments.Definition) *segments.Writer

func valkeyWriter(t *testing.T, srv *admintest.Stub, def *segments.Definition) *segments.Writer {
	t.Helper()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{srv.Addr()}, DisableCache: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{*def})
	require.NoError(t, err)

	return writer
}

func redisWriter(t *testing.T, srv *admintest.Stub, def *segments.Definition) *segments.Writer {
	t.Helper()

	client := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = client.Close() })

	backend, err := redisstore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{*def})
	require.NoError(t, err)

	return writer
}

// TestWriter_scanHandOver pins that a scan of a set or of member keys which another server takes over between two pages
// never gives a part of the members: the read starts again, and a call that cannot read the segment whole writes
// nothing.
func TestWriter_scanHandOver(t *testing.T) {
	t.Parallel()

	ids := []string{"a", "b", "c", "d", "e", "f"}
	set := segments.Definition{Name: segVIP, Key: "k:{h}"}
	keys := segments.Definition{
		Name: segVIP, Key: "p:", Mode: segments.ModeLookup, Layout: segments.LayoutKeys,
	}

	whole := [3]int64{0, 0, int64(len(ids))}

	tests := []struct {
		wantErr     error
		writer      writerOfStub
		name        string
		def         segments.Definition
		wantMembers []string
		wantPlan    [3]int64 // added, removed, unchanged
		handOvers   int
	}{
		{
			name: "valkey set, one hand-over", writer: valkeyWriter, def: set, handOvers: 1,
			wantMembers: ids, wantPlan: whole,
		},
		{
			name: "redis set, one hand-over", writer: redisWriter, def: set, handOvers: 1,
			wantMembers: ids, wantPlan: whole,
		},
		{
			name: "valkey keys, one hand-over", writer: valkeyWriter, def: keys, handOvers: 1,
			wantMembers: ids, wantPlan: whole,
		},
		{
			name: "redis keys, one hand-over", writer: redisWriter, def: keys, handOvers: 1,
			wantMembers: ids, wantPlan: whole,
		},
		{
			name: "valkey set, never whole", writer: valkeyWriter, def: set, handOvers: handOverAlways,
			wantErr: segment.ErrScanInterrupted,
		},
		{
			name: "redis set, never whole", writer: redisWriter, def: set, handOvers: handOverAlways,
			wantErr: segment.ErrScanInterrupted,
		},
		{
			name: "valkey keys, never whole", writer: valkeyWriter, def: keys, handOvers: handOverAlways,
			wantErr: segment.ErrScanInterrupted,
		},
		{
			name: "redis keys, never whole", writer: redisWriter, def: keys, handOvers: handOverAlways,
			wantErr: segment.ErrScanInterrupted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)
			writer := tt.writer(t, srv, &tt.def)

			_, err := writer.Set(t.Context(), segVIP, ids)
			require.NoError(t, err)

			srv.HandOverScans(tt.handOvers)

			// the same list again: a plan from a whole read of the segment changes nothing
			diff, err := writer.Diff(t.Context(), segVIP, ids)
			require.ErrorIs(t, err, tt.wantErr)

			var plan [3]int64
			if diff != nil {
				plan = [3]int64{diff.Added(), diff.Removed(), diff.Unchanged()}
			}

			assert.Equal(t, tt.wantPlan, plan, "added, removed, unchanged")

			srv.HandOverScans(tt.handOvers)

			members, err := membersOf(t.Context(), writer)
			require.ErrorIs(t, err, tt.wantErr)

			if tt.wantErr == nil {
				assert.Equal(t, tt.wantMembers, members)
			}
		})
	}
}

// membersOf is the members of the segment, each once and in order: an iteration may name a member twice.
func membersOf(ctx context.Context, writer *segments.Writer) ([]string, error) {
	var out []string

	for id, err := range writer.Members(ctx, segVIP) {
		if err != nil {
			return nil, err
		}

		out = append(out, id)
	}

	slices.Sort(out)

	return slices.Compact(out), nil
}
