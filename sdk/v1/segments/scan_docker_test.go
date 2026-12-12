//go:build docker

package segments_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

const (
	scanMembers = 100_000
	seedChunk   = 5_000
	freshOne    = "fresh-1"
	freshTwo    = "fresh-2"
)

// scanCalls reads how many times the server ran a command, from its own statistics.
func scanCalls(t *testing.T, client valkey.Client, command string) int64 {
	t.Helper()

	info, err := client.Do(instantCtx(t), client.B().Info().Section("commandstats").Build()).ToString()
	require.NoError(t, err)

	prefix := "cmdstat_" + command + ":calls="

	for line := range strings.SplitSeq(info, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), prefix); ok {
			calls, _, _ := strings.Cut(rest, ",")
			n, parseErr := strconv.ParseInt(calls, 10, 64)
			require.NoError(t, parseErr)

			return n
		}
	}

	return 0
}

// TestDocker_largeSegmentRoundTrips: a Set of a segment of 100,000 members with two changes reads the segment in pages
// of the writer's own size: about members/WriterScanCount round trips, not members/1000. The results are exact.
func TestDocker_largeSegmentRoundTrips(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		segment string
		command string
	}{
		{name: "set layout", segment: segPlain, command: "sscan"},
		{name: "keys layout", segment: segCats, command: "scan"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := valkeyOf(t)

			backend, err := valkeystore.New(client)
			require.NoError(t, err)

			writer, err := segments.New(backend, definitions())
			require.NoError(t, err)

			ids := make([]string, scanMembers)
			for i := range ids {
				ids[i] = "member-" + strconv.Itoa(i)
			}

			seedMembers(t, client, tt.segment, ids)

			// two members leave, two come
			want := append([]string{freshOne, freshTwo}, ids[2:]...)

			require.NoError(t, client.Do(instantCtx(t), client.B().ConfigResetstat().Build()).Error())

			rep, err := writer.Set(instantCtx(t), tt.segment, want)
			require.NoError(t, err)

			assert.EqualValues(t, 2, rep.Added)
			assert.EqualValues(t, 2, rep.Removed)
			assert.EqualValues(t, scanMembers-2, rep.Unchanged)

			// the page is a hint: the server may return fewer or more, so the bound is twice the ideal
			calls := scanCalls(t, client, tt.command)
			bound := int64(2 * scanMembers / segmentadmin.WriterScanCount)

			assert.Positive(t, calls, "the store was read")
			assert.LessOrEqual(t, calls, bound, "%s round trips for %d members", tt.command, scanMembers)
		})
	}
}

// seedMembers writes the ids as the members of the segment: a set, or one key per id.
func seedMembers(t *testing.T, client valkey.Client, segment string, ids []string) {
	t.Helper()

	for from := 0; from < len(ids); from += seedChunk {
		cmds := make(valkey.Commands, 0, seedChunk)

		for _, id := range ids[from:min(from+seedChunk, len(ids))] {
			if segment == segCats {
				cmds = append(cmds, client.B().Set().Key(catsKey+id).Value("1").Build())
			} else {
				cmds = append(cmds, client.B().Sadd().Key(plainKey).Member(id).Build())
			}
		}

		for _, reply := range client.DoMulti(instantCtx(t), cmds...) {
			require.NoError(t, reply.Error())
		}
	}
}
