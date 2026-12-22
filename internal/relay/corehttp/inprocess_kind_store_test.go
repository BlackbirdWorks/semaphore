package corehttp_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	kindStoreMember    = "alice"
	kindStoreNonMember = "bob"
)

const kindStoreFlagsYAML = `
kind-lookup-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("audience-lookup")', variation: on}
  defaultRule: {name: default, variation: off}
kind-snapshot-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("audience-snapshot")', variation: on}
  defaultRule: {name: default, variation: off}
`

// A relay with a snapshot and a lookup segment over a store that holds one member (alice): the flag that names each is
// answered over OFREP as a member (on) and a non-member (off) really are, and the configuration route refuses the same
// flags for an in-process provider with the reason of the kind. The refusal does not depend on what the store holds,
// but a store that answers shows that it is the kind, and not a store failure, that the reason follows.
func TestE2E_FlagConfigurationRefusesWhatARealStoreAnswers(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.PutSet("aud", kindStoreMember)

	rig := newV2With(t, &v2Options{
		connections: "  audiences: {type: valkey, addresses: [\"" + stub.Address() + "\"], forceSingleClient: true}\n",
		extra:       resolverSection, cold: true,
	})
	rig.flags[compatFlagsObject] = []byte(kindStoreFlagsYAML)
	rig.segments = map[string][]byte{compatSegObject: []byte(segHeaderYAML +
		"  - name: audience-lookup\n    connection: audiences\n    mode: lookup\n    key: aud\n" +
		"  - name: audience-snapshot\n    connection: audiences\n    mode: snapshot\n    key: aud\n")}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{compatFlagsObject}, SegmentSources: []string{compatSegObject},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)
	awaitStoresConnected(t, rig, 1)

	tests := []struct {
		name       string
		flag       string
		key        string
		wantValue  string
		wantReason string
	}{
		{name: "lookup member", flag: "kind-lookup-flag", key: kindStoreMember, wantValue: `"value":true`},
		{name: "lookup non-member", flag: "kind-lookup-flag", key: kindStoreNonMember, wantValue: `"value":false`},
		{name: "snapshot member", flag: "kind-snapshot-flag", key: kindStoreMember, wantValue: `"value":true`},
		{name: "snapshot non-member", flag: "kind-snapshot-flag", key: kindStoreNonMember, wantValue: `"value":false`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				code, body := ofrepValue(t, rig, tt.flag, tt.key)
				if !assert.Equal(collect, http.StatusOK, code, string(body)) {
					return
				}

				assert.Contains(collect, string(body), tt.wantValue)
				assert.Contains(collect, string(body), `"reason":"TARGETING_MATCH"`)
				assert.NotContains(collect, string(body), "STORE_ERROR")
			}, waitBound, time.Millisecond)
		})
	}

	// the snapshot is written into the rules once the relay holds its members: the refresh builds the flag set again, so
	// the route follows the store a moment after the OFREP answer does
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		code, _, body := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
		if !assert.Equal(collect, http.StatusOK, code, string(body)) {
			return
		}

		assert.Contains(collect, string(body), `"semaphore_in_process_refused":"`+flagdef.LookupSegmentRefusal+`"`)
		assert.Contains(collect, string(body), `"segments":["audience-snapshot"],"requiresServerEvaluation":false`)
		assert.Contains(collect, string(body), `"query":"(targetingKey in [\"`+kindStoreMember+`\"])"`)
		assert.NotContains(collect, string(body), flagdef.SnapshotSegmentRefusal)
	}, waitBound, time.Millisecond)
}
