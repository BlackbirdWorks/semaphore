//go:build docker

package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

const (
	sdkSegment = "vip"
	sdkMember  = "grace"
	sdkAda     = "ada"

	sdkMetaFlagsYAML = `
f-vip:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("vip")', variation: on}
  defaultRule: {name: default, variation: off}
f-hand:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("hand")', variation: on}
  defaultRule: {name: default, variation: off}
`
	// Two snapshot segments with no version: vip is written by the SDK, hand by hand.
	sdkMetaSegmentsYAML = segHeaderYAML +
		"  - name: vip\n    connection: audiences\n    mode: snapshot\n" +
		"  - name: hand\n    connection: audiences\n    mode: snapshot\n    key: hand-set\n"

	// The default version interval is 5s: a change is seen within it, and the first read within a second of the start.
	sdkMetaWait = 40 * time.Second
)

// A snapshot segment that declares no version follows what the SDK writer records: after a Set of the real writer,
// the relay serves the new members within the version interval with no other signal, and says in its status that the
// version comes from the SDK. A segment that nobody wrote through the SDK still follows its set as before.
func TestE2E_SnapshotFollowsTheSDKMetadata(t *testing.T) {
	t.Parallel()

	store := startValkey(t)

	backend, err := valkeystore.New(store.client)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{{Name: sdkSegment, Mode: segments.ModeSnapshot}})
	require.NoError(t, err)

	_, err = writer.Set(t.Context(), sdkSegment, []string{sdkAda})
	require.NoError(t, err)

	store.add(t, "hand-set", "hal")

	rig := newV2With(t, &v2Options{
		connections: "  audiences: {type: valkey, addresses: [\"" + store.address + "\"], forceSingleClient: true, " +
			"lookupTimeout: 300ms, timeouts: {connect: 500ms}}\n",
		extra: resolverSection, cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(sdkMetaFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(sdkMetaSegmentsYAML)}
	rig.sets = valkeyRigSets()

	rig.publish(t)
	rig.poll(t)

	await := func(flag, key string, want bool, msg string) {
		t.Helper()

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			got, evalErr := tryEval(rig, flag, key)
			if !assert.NoError(collect, evalErr, msg) {
				return
			}

			assert.Equal(collect, want, isMember(got), "%s: %+v", msg, got)
		}, sdkMetaWait, poll, msg)
	}

	await("f-vip", sdkAda, true, "the member that the SDK wrote")
	await("f-vip", sdkMember, false, "not yet a member")

	_, err = writer.Set(t.Context(), sdkSegment, []string{sdkAda, sdkMember})
	require.NoError(t, err)

	await("f-vip", sdkMember, true, "the next Set is served within the version interval, with no version key")

	_, err = writer.Set(t.Context(), sdkSegment, []string{sdkMember})
	require.NoError(t, err)

	await("f-vip", sdkAda, false, "a member that the writer removed is gone")

	status := rig.core.Status().Segments.Sets[setName].Snapshots
	assert.Equal(t, segmentruntime.VersionFromSDK, status[sdkSegment].VersionSource)
	assert.Equal(t, int64(3), status[sdkSegment].SDK.Version, "one version for each changing call")
	require.NotNil(t, status[sdkSegment].SDK.Members)
	assert.Equal(t, int64(1), *status[sdkSegment].SDK.Members)
	assert.Equal(t, time.UTC, status[sdkSegment].SDK.UpdatedAt.Location())

	// the ops port says the same
	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	var shown []model.SegmentVersionInfo

	for i := range info.Config.FlagSets {
		if info.Config.FlagSets[i].Name == setName {
			shown = info.Config.FlagSets[i].Segments.DynamicStates.Snapshots
		}
	}

	require.Len(t, shown, 2)
	assert.Equal(t, "hand", shown[0].Name)
	assert.Empty(t, shown[0].VersionSource)
	assert.Equal(t, sdkSegment, shown[1].Name)
	assert.Equal(t, "sdk", shown[1].VersionSource)
	assert.Equal(t, int64(3), shown[1].SDK.Version)

	// written by hand: no metadata, the set is pulled at every refresh as before
	await("f-hand", "hal", true, "a member of the hand written set")
	store.add(t, "hand-set", "hana")
	await("f-hand", "hana", true, "a hand written set is still read at every refresh")

	assert.Empty(t, status["hand"].VersionSource)
	assert.Zero(t, status["hand"].SDK)
}

// A store that goes away while the relay follows the SDK metadata is an outage like any other: the segment keeps its
// members, the status says that the metadata shown is the last good read (stale), and the relay and the answers are
// healthy again when the store is back and the writer changed the set meanwhile.
func TestE2E_SnapshotMetadataOutageIsStale(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	proxy := newOutage(t, store.address)

	backend, err := valkeystore.New(store.client)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{{Name: sdkSegment, Mode: segments.ModeSnapshot}})
	require.NoError(t, err)

	_, err = writer.Set(t.Context(), sdkSegment, []string{sdkAda})
	require.NoError(t, err)

	rig := newV2With(t, &v2Options{
		connections: "  audiences: {type: valkey, addresses: [\"" + proxy.address() + "\"], forceSingleClient: true, " +
			"lookupTimeout: 300ms, timeouts: {connect: 500ms}}\n",
		extra: resolverSection, cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(sdkMetaFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(sdkMetaSegmentsYAML)}
	rig.sets = valkeyRigSets()

	rig.publish(t)
	rig.poll(t)

	// the entry must be there: a missing entry reads as not stale and would pass the recovered phase for nothing
	staleIs := func(want bool) bool {
		entry, ok := rig.core.Status().Segments.Sets[setName].Snapshots[sdkSegment]

		return ok && entry.SDK.Stale == want
	}

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, evalErr := tryEval(rig, "f-vip", sdkAda)
		if assert.NoError(collect, evalErr) {
			assert.True(collect, isMember(got), "%+v", got)
		}
	}, sdkMetaWait, poll, "loaded")
	assert.True(t, staleIs(false))

	proxy.setDown(true)

	require.Eventually(t, func() bool { return staleIs(true) }, sdkMetaWait, poll,
		"the status says that the metadata is the last good read")

	snapshots := rig.core.Status().Segments.Sets[setName].Snapshots[sdkSegment]
	assert.Equal(t, segmentruntime.VersionFromSDK, snapshots.VersionSource)
	assert.Equal(t, int64(1), snapshots.SDK.Version, "the last good read")

	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	var shown []model.SegmentVersionInfo

	for i := range info.Config.FlagSets {
		if info.Config.FlagSets[i].Name == setName {
			shown = info.Config.FlagSets[i].Segments.DynamicStates.Snapshots
		}
	}

	var found, infoStale bool

	for i := range shown {
		if shown[i].Name == sdkSegment {
			found, infoStale = true, shown[i].SDK.Stale
		}
	}

	require.True(t, found, "/info lists the segment during the outage")
	assert.True(t, infoStale, "/info says it too")

	_, err = writer.Set(t.Context(), sdkSegment, []string{sdkAda, sdkMember})
	require.NoError(t, err)

	proxy.setDown(false)

	require.Eventually(t, func() bool { return staleIs(false) }, sdkMetaWait, poll, "a poll that works ends it")

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, evalErr := tryEval(rig, "f-vip", sdkMember)
		if assert.NoError(collect, evalErr) {
			assert.True(collect, isMember(got), "%+v", got)
		}
	}, sdkMetaWait, poll, "the change made during the outage is pulled")
}

// A lookup segment that declares no version follows what the SDK writer records too: the relay drops the cached
// answers of that segment after one metadata poll, so a member that the writer added (and one that it removed) is
// served within the version interval, with no version key and no wait for the cache to expire. The clock of this
// package is frozen, so a cached answer never expires by itself: only the metadata can change it.
func TestE2E_LookupFollowsTheSDKMetadata(t *testing.T) {
	t.Parallel()

	for _, layout := range []segments.Layout{segments.LayoutSet, segments.LayoutKeys} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()

			store := startValkey(t)

			backend, err := valkeystore.New(store.client)
			require.NoError(t, err)

			writer, err := segments.New(backend, []segments.Definition{
				{Name: sdkSegment, Mode: segments.ModeLookup, Layout: layout},
			})
			require.NoError(t, err)

			_, err = writer.Set(t.Context(), sdkSegment, []string{sdkAda})
			require.NoError(t, err)

			rig := newV2With(t, &v2Options{
				connections: "  audiences: {type: valkey, addresses: [\"" + store.address + "\"], " +
					"forceSingleClient: true, lookupTimeout: 300ms, timeouts: {connect: 500ms}}\n",
				extra: resolverSection, cold: true,
			})
			rig.flags[dynFlagsObject] = []byte(sdkMetaFlagsYAML)
			rig.segments = map[string][]byte{segObjectName: []byte(segHeaderYAML +
				"  - name: vip\n    connection: audiences\n    mode: lookup\n    layout: " + string(layout) + "\n" +
				"    lru: {hold: false}\n")}
			rig.sets = valkeyRigSets()

			rig.publish(t)
			rig.poll(t)

			await := func(key string, want bool, msg string) {
				t.Helper()

				require.EventuallyWithT(t, func(collect *assert.CollectT) {
					got, evalErr := tryEval(rig, "f-vip", key)
					if !assert.NoError(collect, evalErr, msg) {
						return
					}

					assert.Equal(collect, want, isMember(got), "%s: %+v", msg, got)
				}, sdkMetaWait, poll, msg)
			}

			await(sdkAda, true, "the member that the writer wrote")
			await(sdkMember, false, "not a member yet: the negative answer is cached")

			_, err = writer.Add(t.Context(), sdkSegment, []string{sdkMember})
			require.NoError(t, err)

			await(
				sdkMember,
				true,
				"the added member is served within the interval, though the negative answer was cached",
			)

			_, err = writer.Remove(t.Context(), sdkSegment, []string{sdkAda})
			require.NoError(t, err)

			await(sdkAda, false, "the removed member is served as gone within the interval")
		})
	}
}
