package relaycore_test

import (
	"context"
	"runtime/pprof"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// A core that served flags from a valkey store (the polling lanes, the reads, the connection) and is shut down by its
// context leaves no goroutine behind.
func TestLifecycle_ValkeyFlagSourceLeavesNoGoroutine(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("flags/a.yaml", string(flagsYAML(1)))
	stub.Put("flagsets/one.yaml", setFileOne)

	opts := secretOptions(nil)
	doc := "version: 2\nconnections:\n  src:\n    type: valkey\n    addresses: [\"" + stub.Address() + "\"]\n" +
		"    maxRequestsPerSecond: 1000\n" + quietTail("    - {connection: src, prefix: flagsets/}\n", "")
	label := t.Name()

	// the goroutines the test starts carry the label; the test goroutine gives its label back before the check
	pprof.SetGoroutineLabels(pprof.WithLabels(t.Context(), pprof.Labels(labelKey, label)))

	harness := startFlags(t, doc, opts, &flagStore{})
	harness.awaitGeneration(t, 1)
	harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

	assert.NotEmpty(t, goroutinesLabelled(labelKey, label), "the label reaches the goroutines of the core")

	harness.cancel()

	stop, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, harness.core.Shutdown(stop))

	// the test goroutine itself no longer carries the label
	pprof.SetGoroutineLabels(t.Context())

	assert.Empty(t, settledGoroutines(label))
}
