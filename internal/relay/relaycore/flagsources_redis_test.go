package relaycore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// A redis connection with a flag file keeps its state like the other incremental stores: the status names the file, how
// it was read, and the count the sorted set differs by when it holds a member that has no key.
func TestCore_FlagsSection_RedisIncrementalStatus(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("flag:"+flagName, `{"variations":{"v":7},"defaultRule":{"variation":"v"}}`)
	stub.PutMember("flag::updated", "flag:"+flagName, 1000)
	stub.PutMember("flag::updated", "flag:orphan", 1000)
	stub.SetTime(1_000_000)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	doc := "version: 2\nconnections:\n  cache:\n    type: redis\n    addresses: [\"" + stub.Address() + "\"]\n" +
		"    flagFiles: [{key: flags.json, prefix: \"flag:\"}]\n" +
		"flags:\n  sources:\n    - {connection: cache, key: flags.json}\n" +
		"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

	harness := startFlags(t, doc, opts, &flagStore{})
	harness.awaitGeneration(t, 1)

	got, route := harness.value("")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 7, got)

	incremental := harness.core.Status().Incremental
	require.Len(t, incremental, 1)
	assert.Equal(t, "cache", incremental[0].Connection)
	require.Len(t, incremental[0].Files, 1)

	file := incremental[0].Files[0]
	assert.Equal(t, "flags.json", file.File)
	assert.True(t, file.Unreconciled)
	assert.Equal(t, 1, file.CountOffset)
	assert.True(t, file.StoreClockSupplied)
}
