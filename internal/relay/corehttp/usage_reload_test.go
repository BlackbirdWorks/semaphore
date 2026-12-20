package corehttp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
)

const (
	keyTwo   = "flag-2"
	keyThree = "flag-3"
)

// A reload that keeps the flag names of a flag set hands its usage counters to the next generation; one that changes
// them does not. Either way every answer is counted once: the one of a request that holds the generation the reload
// replaced, and the ones of the requests that meet the new generation.
func TestAdapter_UsageAcrossReloads(t *testing.T) {
	t.Parallel()

	const revision = "# revision 1\n"

	tests := []struct {
		want       map[string]int64
		name       string
		reloadWith string
		// before are the flags counted through the old generation, after through the new one, last through the old one
		// again after the reload.
		before []string
		after  []string
		last   []string
	}{
		{
			name:       "same-flags",
			reloadWith: loadtest.ManyFlagsYAML(3) + revision,
			before:     []string{keyZero, keyOne},
			after:      []string{keyZero, keyOne},
			last:       []string{keyZero},
			want:       map[string]int64{keyFlag0: 3, keyFlag1: 2},
		},
		{
			name:       "added",
			reloadWith: loadtest.ManyFlagsYAML(4),
			before:     []string{keyZero},
			after:      []string{keyZero, keyThree},
			last:       []string{keyZero},
			want:       map[string]int64{keyFlag0: 3, keyFlag3: 1},
		},
		{
			name:       "removed",
			reloadWith: loadtest.ManyFlagsYAML(2),
			before:     []string{keyOne, keyTwo},
			after:      []string{keyZero, keyOne, keyTwo},
			last:       []string{keyTwo},
			want:       map[string]int64{keyFlag0: 1, keyFlag1: 2, keyFlag2: 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))

			adapter := corehttp.NewAdapter(rig.core)
			adapter.UsageWith(rig.core.Usage())

			old, err := adapter.FlagSet(tenantKey)
			require.NoError(t, err)

			for _, flag := range tt.before {
				old.Capabilities().Usage.CountUsage(flag)
			}

			rig.flags[flagsObject] = []byte(tt.reloadWith)
			rig.publish(t)
			rig.poll(t)

			next, err := adapter.FlagSet(tenantKey)
			require.NoError(t, err)

			for _, flag := range tt.after {
				next.Capabilities().Usage.CountUsage(flag)
			}

			for _, flag := range tt.last {
				old.Capabilities().Usage.CountUsage(flag)
			}

			got := rig.endWindow(t, time.Minute, len(tt.want))
			assert.Equal(t, tt.want, recordCounts(got))
		})
	}
}
