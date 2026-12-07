package corehttp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// A request that loaded a runtime just before a swap replaced it must still count its answer on the usage counters of
// the runtime that is live: the exporters keep seeing it. A flag only the replaced runtime had is refused, and it
// makes no record.
func TestAdapter_UsageOfAReplacedRuntime(t *testing.T) {
	t.Parallel()

	// the runtime of the first generation holds flag-0 to flag-2; the live one holds flag-0 only
	rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))
	replaced := rig.core.Holder().Load()

	rig.flags[flagsObject] = []byte(loadtest.ManyFlagsYAML(1))
	rig.publish(t)
	rig.poll(t)
	require.NotSame(t, replaced, rig.core.Holder().Load(), "the swap happened")

	// the lookup of the adapter loads the runtime that is already replaced: the swap came after its load
	adapter := corehttp.NewAdapter(
		rig.core,
		corehttp.WithRuntimeLoader(func() *flagruntime.Runtime { return replaced }),
	)
	adapter.UsageWith(rig.core.Usage())

	found, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	counter := found.Capabilities().Usage

	tests := []struct {
		name string
		flag string
		want bool
	}{
		{name: "a flag of both generations", flag: keyZero, want: true},
		{name: "a flag only the replaced generation had", flag: keyOne, want: false},
		{name: "a flag nothing has", flag: "nope", want: false},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.want, counter.CountUsage(tt.flag), tt.name)
	}

	counter.CountUsageList([]string{keyZero, keyOne})

	got := rig.endWindow(t, time.Minute, 1)
	assert.Equal(
		t,
		map[string]int64{keyFlag0: 2},
		recordCounts(got),
		"the live flag counted, the removed one made no series",
	)
}
