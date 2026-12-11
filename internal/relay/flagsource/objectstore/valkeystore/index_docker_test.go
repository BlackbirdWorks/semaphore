//go:build docker

package valkeystore_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	dockerFlags   = 200
	dockerForeign = 100_000
	seedBatch     = 5000
)

// commandCalls is how many times the server ran a command since the statistics were reset (INFO commandstats).
func commandCalls(t *testing.T, admin *admin, command string) int {
	t.Helper()

	info, err := admin.Do(t.Context(), admin.B().Info().Section("commandstats").Build()).ToString()
	require.NoError(t, err)

	for line := range strings.SplitSeq(info, "\n") {
		rest, found := strings.CutPrefix(line, "cmdstat_"+command+":calls=")
		if !found {
			continue
		}

		count, _, _ := strings.Cut(rest, ",")
		calls, convErr := strconv.Atoi(count)
		require.NoError(t, convErr)

		return calls
	}

	return 0
}

// seedForeign writes keys that are no flags (the member keys of a segment of the keys layout).
func seedForeign(tb testing.TB, admin *admin, count int) {
	tb.Helper()

	for start := 0; start < count; start += seedBatch {
		cmds := make(valkey.Commands, 0, seedBatch)

		for i := start; i < min(start+seedBatch, count); i++ {
			cmds = append(cmds, admin.B().Set().Key("segment:member:"+strconv.Itoa(i)).Value("1").Build())
		}

		for _, res := range admin.DoMulti(tb.Context(), cmds...) {
			require.NoError(tb, res.Error())
		}
	}
}

func seedFlags(tb testing.TB, admin *admin, prefix string, indexed bool) {
	tb.Helper()

	for i := range dockerFlags {
		name := "f" + pad(i)

		if indexed {
			require.NoError(tb, plainWrite(tb.Context(), admin, prefix, name, flagOne))
		} else {
			set(tb, admin, prefix+name, flagOne)
		}
	}
}

// With 200 flags and 100,000 other keys in the database, a full read through the index does not walk the keys, and the
// same database without the index is read by a SCAN of all of them and serves the same flags.
func TestDocker_ValkeyStore_FullReadWithForeignKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		indexed   bool
		wantScans bool
	}{
		{name: "with the sorted set", indexed: true, wantScans: false},
		{name: "without the sorted set", indexed: false, wantScans: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := segmenttest.StartServer(t, segmenttest.ValkeyImage)
			admin := adminOn(t, server)

			seedForeign(t, admin, dockerForeign)
			seedFlags(t, admin, prefixGOFF, tt.indexed)
			require.NoError(t, admin.Do(t.Context(), admin.B().ConfigResetstat().Build()).Error())

			store := realStore(t, server, goffFile(prefixGOFF))

			first, err := read(t.Context(), store, goffKey, "")
			require.NoError(t, err)
			assert.Equal(t, dockerFlags, strings.Count(string(first.Bytes), `"defaultRule"`))

			scans := commandCalls(t, admin, "scan")

			if tt.wantScans {
				assert.GreaterOrEqual(t, scans, dockerForeign/scanCount, "the SCAN walks the whole database")
			} else {
				assert.Zero(t, scans, "no SCAN: the flags come from the index")
				assert.Equal(t, dockerFlags, commandCalls(t, admin, "strlen"), "one STRLEN for each flag and no more")
			}
		})
	}
}

// A read-only replica (a secondary region of a Global Datastore) serves a full read through the index, a read that
// finds only what changed, and a full read of a prefix that has no index: every command of the read is a read command.
func TestDocker_ValkeyStore_ReadOnlyReplica(t *testing.T) {
	t.Parallel()

	primary, replica := segmenttest.StartReplicaPair(t)
	write := adminOn(t, primary)

	const plainPrefix = "plain:"

	seedFlags(t, write, prefixGOFF, true)
	seedFlags(t, write, plainPrefix, false)
	primary.AwaitReplica(t)

	refused := adminOn(t, replica).Do(t.Context(), write.B().Set().Key("x").Value("1").Build()).Error()
	require.ErrorContains(t, refused, "READONLY", "the replica takes no write")

	store := realStore(t, replica, func(cfg *valkeystore.Config) {
		cfg.FlagFiles = []valkeystore.FlagFile{
			{Key: goffKey, Prefix: prefixGOFF}, {Key: "plain/flags.json", Prefix: plainPrefix},
		}
	})

	first, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.Equal(t, dockerFlags, strings.Count(string(first.Bytes), `"defaultRule"`), "a full read through the index")

	_, err = read(t.Context(), store, goffKey, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	require.NoError(t, plainWrite(t.Context(), write, prefixGOFF, "f0003", flagTwo))
	primary.AwaitReplica(t)

	changed, err := read(t.Context(), store, goffKey, first.ETag)
	require.NoError(t, err)
	assert.Contains(t, string(changed.Bytes), `"b":2`, "the read found the flag that changed")

	plain, err := read(t.Context(), store, "plain/flags.json", "")
	require.NoError(t, err)
	assert.Equal(t, dockerFlags, strings.Count(string(plain.Bytes), `"defaultRule"`), "a full read with no index")

	for _, one := range store.Stats() {
		if one.Key == goffKey {
			assert.Positive(t, one.Stats.DeltaPasses, "the change was read by a delta")
		}
	}
}
