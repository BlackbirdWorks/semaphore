//go:build docker

package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const valkeySegDocHeld = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
	"  - name: audience\n    connection: audiences\n    mode: lookup\n    key: aud\n" +
	"    version: {key: aud-version, interval: 100ms}\n"

// A lookup segment that holds its set whole answers through an outage from the set, also for an id that was never
// asked, and recovers with the store. The clock of this package is frozen, so the set never reaches its ttl here: the
// end of the answers at the ttl is the row of the chaos tests (internal/loadtest/segments) and of the resolver tests.
func TestE2E_ValkeyHeldSegmentThroughAnOutage(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	proxy := newOutage(t, store.address)
	rig := valkeyRig(t, proxy.address())

	store.add(t, "aud", "alice")
	store.setVersion(t, "1")

	rig.segments[segObjectName] = []byte(valkeySegDocHeld)
	rig.publish(t)
	rig.poll(t)

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		held := false

		for _, set := range rig.core.Status().Segments.Sets {
			held = held || set.Lookups["audience"].Held
		}

		assert.True(collect, held, "the relay holds the set of the segment")
	}, eventually, poll, "the set is held")

	awaitEval(t, rig, "alice", isMember, "a member of the held set is targeted")

	proxy.setDown(true)

	got, err := tryEval(rig, "dyn-flag", "carol")
	require.NoError(t, err)
	assert.False(t, got.Value)
	assert.Nil(
		t, got.Metadata[flagruntime.MetadataSegmentStatus], "an id never asked is answered by the set: no STORE_ERROR",
	)

	got, err = tryEval(rig, "dyn-flag", "alice")
	require.NoError(t, err)
	assert.True(t, isMember(got))
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	proxy.setDown(false)
	store.add(t, "aud", "bob")
	store.setVersion(t, "2")

	awaitEval(t, rig, "bob", isMember, "the held set is read again when the store is back")
}
