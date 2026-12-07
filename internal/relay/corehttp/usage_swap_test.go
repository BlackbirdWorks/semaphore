package corehttp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
)

// A request that holds the flag set of a runtime that a swap replaces before it counts its answer must still count
// it: the exporters keep seeing it, once. The request routed in the old generation and answered from it, so the count
// is of that generation, every flag it held included.
func TestAdapter_UsageOfAnAnswerAcrossASwap(t *testing.T) {
	t.Parallel()

	// the first generation holds flag-0 to flag-2; the live one holds flag-0 only
	rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))

	adapter := corehttp.NewAdapter(rig.core)
	adapter.UsageWith(rig.core.Usage())

	held, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	replaced := rig.core.Holder().Load()

	rig.flags[flagsObject] = []byte(loadtest.ManyFlagsYAML(1))
	rig.publish(t)
	rig.poll(t)
	require.NotSame(t, replaced, rig.core.Holder().Load(), "the swap happened")

	counter := held.Capabilities().Usage

	assert.True(t, counter.CountUsage(keyZero), "a flag of both generations")
	assert.True(t, counter.CountUsage(keyOne), "a flag only the replaced generation had, answered by it")
	assert.False(t, counter.CountUsage("nope"), "a flag nothing has")

	counter.CountUsageList([]string{keyZero})

	got := rig.endWindow(t, time.Minute, 2)
	assert.Equal(t, map[string]int64{keyFlag0: 2, keyFlag1: 1}, recordCounts(got), "every answer is counted once")

	// a request that comes after the swap meets the live generation: a flag it removed is refused
	next, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	assert.False(t, next.Capabilities().Usage.CountUsage(keyOne), "the live generation has no such flag")
}
