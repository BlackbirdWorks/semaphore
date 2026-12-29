package corehttp_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// onErrorFlags has one flag with a rule on a store segment; the rules differ in the onError of the rule only.
const onErrorFlags = `
dyn-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
match-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', onError: match, variation: on}
  defaultRule: {name: default, variation: off}
`

// A store that does not answer within the lookup timeout is a store failure for the evaluation: the answer follows the
// onError of the segment (and of the rule), the answer says STORE_ERROR, and the evaluation is counted once in the
// usage records, whatever the outcome of the lookup. The whole body of the answer is pinned.
func TestE2E_FailedSegmentLookupAnswersByOnErrorAndCountsOnce(t *testing.T) {
	t.Parallel()

	// answer is the whole body of the answer of an evaluation that ended with a failed lookup
	answer := func(flag string, value bool, reason, variant, rule string) string {
		// no rule name: the default rule answered, after the rule failed or did not match
		meta := `{"semaphore_defaultRule":true,"semaphore_segmentStatus":"STORE_ERROR"}`
		if rule != "" {
			meta = `{"evaluatedRuleName":"` + rule + `","semaphore_segmentStatus":"STORE_ERROR"}`
		}

		return fmt.Sprintf(`{"key":%q,"value":%t,"reason":%q,"variant":%q,"metadata":%s}`,
			flag, value, reason, variant, meta)
	}

	tests := []struct {
		name    string
		onError string
		flag    string
		want    string
	}{
		{
			name: "default is not a member", flag: parityDynFlag,
			want: answer(parityDynFlag, false, "TARGETING_MATCH", "off", ""),
		},
		{
			name: segMember, onError: segMember, flag: parityDynFlag,
			want: answer(parityDynFlag, true, "TARGETING_MATCH", "on", "audience"),
		},
		{
			name: "unknown skips the rule", onError: unknownKey, flag: parityDynFlag,
			want: answer(parityDynFlag, false, "TARGETING_MATCH", "off", ""),
		},
		{
			name: "unknown with a rule that matches on error", onError: unknownKey, flag: "match-flag",
			want: answer("match-flag", true, "TARGETING_MATCH", "on", "audience"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHungStore(t)
			doc := segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
				"  - name: audience\n    connection: audiences\n    mode: lookup\n"

			if tt.onError != "" {
				doc += "    onError: " + tt.onError + "\n"
			}

			rig := newUsageRigWith(t, &v2Options{
				connections: "  audiences: {type: redis, addresses: [\"" + store.address + "\"], lookupTimeout: 150ms, " +
					"timeouts: {connect: 1m, read: 1m, write: 1m}}\n",
				cold:  true,
				flags: onErrorFlags,
			})
			rig.segments = map[string][]byte{segObjectName: []byte(doc)}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			// a lookup reaches the store only when the relay has taken the store for reachable
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				info, code, err := tryInfo(t.Context(), rig.v2)
				if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, code) ||
					!assert.NotNil(collect, info) {
					return
				}

				if assert.Len(collect, info.SegmentStores, 1) {
					assert.Equal(collect, "connected", info.SegmentStores[0].State)
				}
			}, waitBound, time.Millisecond)

			status, body := ofrepValue(t, rig.v2, tt.flag, "alice")

			require.Equal(t, http.StatusOK, status, string(body))
			assert.JSONEq(t, tt.want, string(body))

			// one evaluation, one count, whatever the outcome of the lookup
			records := rig.endWindow(t, time.Minute, 1)
			assert.Equal(t, map[string]int64{"tenant/" + tt.flag: 1}, recordCounts(records))
		})
	}
}
