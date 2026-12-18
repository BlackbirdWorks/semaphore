package corehttp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

const (
	statusStale = "STALE"

	staleSegment = "audience"
	// staleRule is the rule of dyn-flag that targets the segment.
	staleRule    = "audience"
	staleMember  = "u1"
	staleVersion = "aud-version"

	// masterDown is what a replica that lost its primary answers to a read when it must not serve stale data.
	masterDown = "-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.\r\n"

	// staleConnectionName is the connection of the segments in the bootstrap file of the rig.
	staleConnectionName = "audiences"

	// metaInterval is the interval of the read of the metadata of the segment writer (the relay's default).
	metaInterval = 5 * time.Second

	// failGet and failHmget are the reads that the store fails: the version key, and the metadata of the writer.
	failGet   = "GET"
	failHmget = "HMGET"

	// A snapshot segment that follows its version key, and one with no version that follows the metadata of the writer.
	staleKeySegments = segHeaderYAML + "  - name: audience\n    connection: audiences\n    key: aud\n" +
		"    version: {key: aud-version, interval: 100ms}\n"
	staleMetaSegments = segHeaderYAML + "  - name: audience\n    connection: audiences\n    mode: snapshot\n"
)

// staleConnection is the line of the bootstrap file of a store of the type at the address.
func staleConnection(storeType, address string) string {
	single := ""
	if storeType == kindValkey {
		single = "forceSingleClient: true, "
	}

	return "  audiences: {type: " + storeType + ", addresses: [\"" + address + "\"], " + single +
		"lookupTimeout: 300ms, timeouts: {connect: 1s}}\n"
}

// A snapshot segment that was loaded and whose store then fails every read of its version answers like a healthy
// member with the segment status STALE in the metadata: the held set is kept (the flag still targets the member), the
// failed refresh shows in the status of the held sets of the connection (one set held after a failed refresh, none
// current), and every route reports the same metadata, own metadata kept next to the status. The same for the redis and
// the valkey provider. Only the valkey provider follows the metadata of the segment writer: its failed read of the
// metadata is the stale flag of the segment in the status, with the last good read of the fields.
func TestMetadataParity_SegmentStale(t *testing.T) {
	t.Parallel()

	meta := map[string]string{
		redisproto.MetaFieldVersion:   "1",
		redisproto.MetaFieldUpdatedAt: clock.Now().UTC().Format(time.RFC3339Nano),
		redisproto.MetaFieldMembers:   "1",
		redisproto.MetaFieldLayout:    string(segment.LayoutSet),
		redisproto.MetaFieldMode:      "snapshot",
	}

	wantStale := map[string]any{
		flagruntime.MetadataSegmentStatus: statusStale, "team": spanCore, "evaluatedRuleName": staleRule,
	}

	tests := []struct {
		wantMetadata map[string]any
		arrange      func(stub *dialtest.Stub)
		name         string
		storeType    string
		segments     string
		failCommand  string
		wantSDKStale bool
	}{
		{
			name: "redis version key", storeType: kindRedis, segments: staleKeySegments, failCommand: failGet,
			wantMetadata: wantStale,
		},
		{
			name: "valkey version key", storeType: kindValkey, segments: staleKeySegments, failCommand: failGet,
			wantMetadata: wantStale,
		},
		{
			name: "valkey metadata of the writer", storeType: kindValkey, segments: staleMetaSegments,
			failCommand: failHmget, wantSDKStale: true,
			wantMetadata: wantStale,
			arrange: func(stub *dialtest.Stub) {
				stub.PutHash(redisproto.MetaKey("", staleSegment), meta)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, map[string][]string{
				"aud": {staleMember},
				redisproto.DefaultKey("", staleSegment, segment.LayoutSet): {staleMember},
			}, map[string]string{staleVersion: "1"})

			if tt.arrange != nil {
				tt.arrange(stub)
			}

			rig := newV2With(t, &v2Options{
				connections: staleConnection(tt.storeType, stub.Address()), extra: resolverSection, cold: true,
			})
			rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
			rig.segments = map[string][]byte{segObjectName: []byte(tt.segments)}
			rig.sets = valkeyRigSets()

			rig.publish(t)
			rig.poll(t)

			awaitEval(t, rig, staleMember, isMember, "the set is loaded and the member is targeted")

			stub.FailCommand(tt.failCommand, masterDown)

			// the read of the metadata of the writer runs every 5s: the failure shows at the next one, so the wait covers
			// three intervals, not the usual eight seconds
			awaitEvalWithin(t, rig, staleMember, isStale, "the held set keeps answering, with STALE", 3*metaInterval)

			ends := newEndpoints(corehttp.NewAdapter(rig.source))
			want := map[string]map[string]any{
				routeOFREPSingle: tt.wantMetadata, routeOFREPBulk: tt.wantMetadata,
				routeV1Evaluation: tt.wantMetadata, routeV1AllFlags: tt.wantMetadata,
			}

			assert.Equal(t, want, metadataOfFlag(t, ends, parityDynFlag))

			status := rig.core.Status().Segments

			wantHeld := []segmentruntime.ConnectionSnapshots{{Connection: staleConnectionName, Stale: 1, Members: 1}}

			assert.Equal(t, wantHeld, status.Bindings.Connections, "one set held after a failed refresh, none current")

			shown, ok := status.Sets[setName].Snapshots[staleSegment]
			require.True(t, ok, "the status lists the segment: %+v", status.Sets)
			assert.Equal(t, tt.wantSDKStale, shown.SDK.Stale)

			if tt.wantSDKStale {
				assert.Equal(t, int64(1), shown.SDK.Version, "the fields are the last good read")
			}
		})
	}
}
