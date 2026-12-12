//go:build bench && docker

package segments_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"
)

// The helpers of the load test (load_test.go, bench and docker): no other test uses them.

// seed writes count members "<prefix><n>" to key with pipelined SADD batches, and sets the version key.
func (s *store) seed(tb testing.TB, key, prefix string, count int) {
	tb.Helper()

	const (
		perCommand = 5000
		perPipe    = 40
	)

	var cmds valkey.Commands

	flush := func() {
		for _, res := range s.client.DoMulti(tb.Context(), cmds...) {
			require.NoError(tb, res.Error())
		}

		cmds = cmds[:0]
	}

	for from := 0; from < count; from += perCommand {
		members := make([]string, 0, perCommand)
		for n := from; n < min(count, from+perCommand); n++ {
			members = append(members, prefix+strconv.Itoa(n))
		}

		cmds = append(cmds, s.client.B().Sadd().Key(key).Member(members...).Build())
		if len(cmds) == perPipe {
			flush()
		}
	}

	if len(cmds) > 0 {
		flush()
	}

	s.version(tb, key)
}

// calls returns the number of calls of each command that the server counted (INFO commandstats), by command name.
func (s *store) calls(tb testing.TB) map[string]int64 {
	tb.Helper()

	text, err := s.client.Do(tb.Context(), s.client.B().Info().Section("commandstats").Build()).ToString()
	require.NoError(tb, err)

	out := map[string]int64{}

	for line := range strings.SplitSeq(text, "\n") {
		name, rest, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok || !strings.HasPrefix(name, "cmdstat_") {
			continue
		}

		raw, _, _ := strings.Cut(strings.TrimPrefix(rest, "calls="), ",")
		n, convErr := strconv.ParseInt(raw, 10, 64)
		require.NoError(tb, convErr, line)

		out[strings.TrimPrefix(name, "cmdstat_")] = n
	}

	return out
}
