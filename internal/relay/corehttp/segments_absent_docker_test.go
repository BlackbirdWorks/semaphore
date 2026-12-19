//go:build docker

package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// absentOnErrors returns the values of onError of a segment.
func absentOnErrors() []string { return []string{onErrNot, onErrMember, unknownKey} }

const (
	ruleBase  = "base"
	ruleMatch = "match"
)

// absentName is the name of the segment of a mode (lk or sn) and an onError: segment names are lower case.
func absentName(mode, onError string) string { return mode + "-" + strings.ToLower(onError) }

// absentRig is a relay with, for each onError, one lookup segment and one snapshot segment whose keys are absent in the
// real store, both with missingKey: unknown, and two flags on each (a plain rule, and a rule with onError: match).
func absentRig(tb testing.TB, kind, address string) *v2 {
	tb.Helper()

	single := ""
	if kind == kindValkey {
		single = singleClient
	}

	var segs, flags strings.Builder

	_, _ = segs.WriteString(segHeaderYAML)

	for _, onError := range absentOnErrors() {
		for _, mode := range []string{"lk", "sn"} {
			name := absentName(mode, onError)
			_, _ = segs.WriteString("  - name: " + name + "\n    connection: audiences\n    key: absent-" +
				name + "\n    missingKey: unknown\n    onError: " + onError + "\n")

			if mode == "lk" {
				_, _ = segs.WriteString("    mode: lookup\n    lru: {hold: false}\n")
			} else {
				_, _ = segs.WriteString("    version: {key: absent-version, interval: 100ms}\n")
			}

			for _, rule := range []string{ruleBase, ruleMatch} {
				ruleOnError := ""
				if rule == ruleMatch {
					ruleOnError = ", onError: match"
				}

				_, _ = flags.WriteString(name + "-" + rule + ":\n  variations: {on: true, off: false}\n" +
					"  targeting:\n    - {name: audience, query: 'targetingKey in segment(\"" + name + "\")'" +
					ruleOnError + ", variation: on}\n  defaultRule: {name: default, variation: off}\n")
			}
		}
	}

	rig := newV2With(tb, &v2Options{
		connections: "  audiences: {type: " + kind + ", addresses: [\"" + address + "\"], " + single +
			"lookupTimeout: 2s, timeouts: {connect: 2s}}\n",
		extra: resolverSection, cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(flags.String())
	rig.segments = map[string][]byte{segObjectName: []byte(segs.String())}
	rig.sets = valkeyRigSets()
	rig.publish(tb)
	rig.poll(tb)

	return rig
}

// answerOf is the whole body of an evaluation without the flag key, which differs between the two segments.
func answerOf(t *testing.T, rig *v2, flag string) map[string]any {
	t.Helper()

	code, body := ofrepValue(t, rig, flag, "alice")
	require.Equal(t, http.StatusOK, code, string(body))

	var got map[string]any

	require.NoError(t, jsonv2.Unmarshal(body, &got, jsonkit.Lenient()))
	delete(got, "key")

	return got
}

// The decision of the owner for missingKey: unknown: a key that is absent in the store gives the same answer in a
// lookup segment and in a snapshot segment, for each onError of the segment and of the rule: value, variant, reason,
// error code and the segment status are identical, and the status is not STORE_ERROR. On a real Valkey and Redis.
func TestE2E_AbsentKeyAnswersTheSameInLookupAndSnapshot(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{kindValkey, kindRedis} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			store := startValkey(t)
			rig := absentRig(t, kind, store.address)

			// a segment whose set is absent counts as read once the relay has asked the store
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				snapshots := infoOf(t, rig).SegmentBindings
				if !assert.NotNil(collect, snapshots) || !assert.NotEmpty(collect, snapshots.Snapshots) {
					return
				}

				assert.Equal(collect, len(absentOnErrors()), snapshots.Snapshots[0].Missing)
			}, waitBound, poll)

			for _, onError := range absentOnErrors() {
				for _, rule := range []string{ruleBase, ruleMatch} {
					t.Run(onError+"/"+rule, func(t *testing.T) {
						t.Parallel()

						lookup := answerOf(t, rig, absentName("lk", onError)+"-"+rule)
						snapshot := answerOf(t, rig, absentName("sn", onError)+"-"+rule)

						assert.Equal(t, snapshot, lookup)

						meta, _ := lookup["metadata"].(map[string]any)
						assert.NotEqual(t, "STORE_ERROR", meta[flagruntime.MetadataSegmentStatus])
						assert.NotContains(t, lookup, "errorCode")
					})
				}
			}
		})
	}
}

// A real failure of the store (the connection is closed) is still a store failure for a lookup segment with
// missingKey: unknown: STORE_ERROR and not a member, on a real Valkey and a real Redis.
func TestE2E_ClosedConnectionIsStillAStoreError(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{kindValkey, kindRedis} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			store := startValkey(t)
			proxy := newOutage(t, store.address)
			rig := absentRig(t, kind, proxy.address())

			awaitEval2(t, rig, absentName("lk", unknownKey)+"-"+ruleBase, func(b evalBody) bool {
				return !b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == nil
			}, "an absent key is healthy while the store answers")

			proxy.setDown(true)

			awaitEval2(t, rig, absentName("lk", unknownKey)+"-"+ruleBase, isStoreError, "a closed connection is STORE_ERROR")
		})
	}
}

// awaitEval2 is awaitEval for the flag of the test.
func awaitEval2(t *testing.T, rig *v2, flag string, want func(evalBody) bool, msg string) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := tryEval(rig, flag, "carol")
		if !assert.NoError(collect, err, msg) {
			return
		}

		assert.True(collect, want(got), "%s: last answer %+v resolver %+v info %+v", msg, got, rig.core.Status().Segments.Resolver, infoOf(t, rig).SegmentStores)
	}, eventually, poll, msg)
}
