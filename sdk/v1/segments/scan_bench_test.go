//go:build docker && bench

package segments_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

const (
	benchMembers = 1_000_000
	benchChunk   = 10_000
	benchSlowLog = 100_000
)

// benchSeed writes the ids as the members of the segment (a set, or one key per id), and as many foreign keys for the
// keys layout, so that the scan has to step over keys that are not members.
func benchSeed(b *testing.B, client valkey.Client, layout string, ids []string) {
	b.Helper()

	write := func(build func(id string) valkey.Completed, from []string) {
		for start := 0; start < len(from); start += benchChunk {
			cmds := make(valkey.Commands, 0, benchChunk)

			for _, id := range from[start:min(start+benchChunk, len(from))] {
				cmds = append(cmds, build(id))
			}

			for _, reply := range client.DoMulti(b.Context(), cmds...) {
				require.NoError(b, reply.Error())
			}
		}
	}

	if layout == segCats {
		write(func(id string) valkey.Completed { return client.B().Set().Key(catsKey + id).Value("1").Build() }, ids)
		write(func(id string) valkey.Completed { return client.B().Set().Key("foreign:" + id).Value("1").Build() }, ids)

		return
	}

	write(func(id string) valkey.Completed { return client.B().Sadd().Key(plainKey).Member(id).Build() }, ids)
}

// benchCalls reads how many times the server ran the command, from its own statistics.
func benchCalls(b *testing.B, client valkey.Client, command string) int64 {
	b.Helper()

	info, err := client.Do(b.Context(), client.B().Info().Section("commandstats").Build()).ToString()
	require.NoError(b, err)

	prefix := "cmdstat_" + command + ":calls="

	for line := range strings.SplitSeq(info, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), prefix); ok {
			calls, _, _ := strings.Cut(rest, ",")
			n, parseErr := strconv.ParseInt(calls, 10, 64)
			require.NoError(b, parseErr)

			return n
		}
	}

	return 0
}

// benchLongest is the longest single command that the server logged, in microseconds.
func benchLongest(b *testing.B, client valkey.Client) int64 {
	b.Helper()

	entries, err := client.Do(b.Context(), client.B().SlowlogGet().Count(benchSlowLog).Build()).ToArray()
	require.NoError(b, err)

	longest := int64(0)

	for _, entry := range entries {
		fields, fieldsErr := entry.ToArray()
		require.NoError(b, fieldsErr)

		usec, usecErr := fields[2].AsInt64()
		require.NoError(b, usecErr)

		longest = max(longest, usec)
	}

	return longest
}

// BenchmarkSet_largeSegment: a Set of a segment of 1,000,000 members with two ids changed, in both layouts (the keys
// layout with 1,000,000 foreign keys in the database). It reports the round trips of the scan, the longest command of
// the server and, with -benchmem, the bytes allocated by the client.
func BenchmarkSet_largeSegment(b *testing.B) {
	for _, layout := range []struct{ name, segment, command string }{
		{name: layoutSet, segment: segPlain, command: "sscan"},
		{name: "keys", segment: segCats, command: "scan"},
	} {
		b.Run(layout.name, func(b *testing.B) {
			srv := startNode(b)

			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(b, err)

			b.Cleanup(client.Close)

			backend, err := valkeystore.New(client)
			require.NoError(b, err)

			writer, err := segments.New(backend, definitions())
			require.NoError(b, err)

			base := make([]string, 0, benchMembers)
			for i := 2; i < benchMembers; i++ {
				base = append(base, "member-"+strconv.Itoa(i))
			}

			lists := [2][]string{
				append(append([]string(nil), base...), freshOne, freshTwo),
				append(append([]string(nil), base...), "fresh-3", "fresh-4"),
			}

			benchSeed(b, client, layout.segment, lists[0])

			require.NoError(b, client.Do(b.Context(), client.B().ConfigSet().ParameterValue().
				ParameterValue("slowlog-max-len", strconv.Itoa(benchSlowLog)).
				ParameterValue("slowlog-log-slower-than", "0").Build()).Error())
			require.NoError(b, client.Do(b.Context(), client.B().ConfigResetstat().Build()).Error())
			require.NoError(b, client.Do(b.Context(), client.B().SlowlogReset().Build()).Error())

			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				rep, setErr := writer.Set(b.Context(), layout.segment, lists[(i+1)%2])
				require.NoError(b, setErr)
				require.EqualValues(b, 2, rep.Added)
				require.EqualValues(b, 2, rep.Removed)
			}

			b.StopTimer()

			b.ReportMetric(float64(benchCalls(b, client, layout.command))/float64(b.N), layout.command+"-calls/op")
			b.ReportMetric(float64(benchLongest(b, client)), "longest-cmd-us")
			b.ReportMetric(float64(segmentadmin.WriterScanCount), "count")
		})
	}
}
