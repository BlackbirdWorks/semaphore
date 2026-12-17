//go:build docker

package events_test

import (
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// callsOf is how many times a server ran a command since it started (INFO commandstats).
func callsOf(t *testing.T, server *segmenttest.Server, command string) int {
	t.Helper()

	client, err := valkey.NewClient(server.ValkeyOption())
	require.NoError(t, err)

	defer client.Close()

	info, err := client.Do(t.Context(), client.B().Info().Section("commandstats").Build()).ToString()
	require.NoError(t, err)

	for line := range strings.SplitSeq(info, "\n") {
		rest, found := strings.CutPrefix(line, "cmdstat_"+command+":calls=")
		if found {
			count, _, _ := strings.Cut(rest, ",")
			calls, convErr := strconv.Atoi(count)
			require.NoError(t, convErr)

			return calls
		}
	}

	return 0
}

// The exporter writes to the primary through its connection; the usage reader answers from the read-only replica
// through the readConnection, with read commands only.
func TestDocker_ValkeyExporter_ReadConnectionIsAReplica(t *testing.T) {
	t.Parallel()

	primary, replica := segmenttest.StartReplicaPair(t)

	cfg, opts := parseDoc(t, "version: 2\nconnections:\n  primary: {type: valkey, addresses: [\""+primary.Addrs[0]+
		"\"], forceSingleClient: true}\n  local: {type: valkey, addresses: [\""+replica.Addrs[0]+
		"\"], forceSingleClient: true}\n"+
		"exporters:\n  e: {kind: valkey, connection: primary, readConnection: local, eventType: usage}\n", nil)

	// far ahead: the server expires the last-use key by its own clock
	used := time.Date(2099, time.December, 1, 12, 0, 0, 0, time.UTC)

	built, err := events.Builder{
		Secrets: opts,
		Now:     func() time.Time { return used },
	}.Exporters(
		t.Context(),
		events.SpecsFrom(cfg),
	)
	require.NoError(t, err)
	require.Len(t, built, 1)

	flushCtx := logctx.With(t.Context(), slog.New(slog.DiscardHandler))

	require.NoError(t, built[0].Config.Exporter.Export(flushCtx,
		[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         usageTheFlag,
			Count:       3,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		})}))

	primary.AwaitReplica(t, replica)

	require.NotNil(t, built[0].Usage)

	reader, closer, err := built[0].Usage.Open(t.Context())
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	last, err := reader.LastUsed(t.Context(), "s", []string{"the-flag"})
	require.NoError(t, err)
	require.Len(t, last, 1)
	assert.Equal(t, "the-flag", last[0].Key)
	assert.True(t, last[0].Seen, "the replica holds what the exporter wrote to the primary")

	assert.Positive(t, callsOf(t, replica, "zmscore"), "the reader asked the replica")
	assert.Zero(t, callsOf(t, primary, "zmscore"), "and the primary was not asked")
}
