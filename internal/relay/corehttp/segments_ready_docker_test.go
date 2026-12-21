//go:build docker

package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// With server.inProcessEvaluation on, a relay that answers /readyz 200 has the members of the snapshot segment that an
// inlined flag uses in the flag set: the first configuration answer after ready carries the member, with no wait.
func TestE2E_ReadyMeansTheSnapshotMemberIsInTheConfiguration(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	store.add(t, "snap", canarySnap)
	require.NoError(
		t,
		store.client.Do(t.Context(), store.client.B().Set().Key("snap-version").Value("1").Build()).Error(),
	)

	rig := newV2With(t, &v2Options{
		connections: "  acl: {type: valkey, addresses: [\"" + store.address + "\"], forceSingleClient: true}\n",
		extra:       resolverSection + "server:\n  inProcessEvaluation: true\n",
		cold:        true,
	})
	rig.flags[dynFlagsObject] = []byte(canaryFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(canarySegmentsYAML)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		code, _ := rig.probe(t, "/readyz")
		assert.Equal(collect, http.StatusOK, code)
	}, eventually, poll, "the relay becomes ready")

	// one look, no waiting: ready is the promise
	status, _, config := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, status)
	assert.Contains(t, string(config), canarySnap)
}
