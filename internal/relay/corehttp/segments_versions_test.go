package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// /info says where the version of each snapshot segment comes from: the key or the value of the definition (the
// metadata of the segment writer needs a Valkey store, see the docker test), and nothing for a segment with no
// version. It calls no store.
func TestE2E_InfoShowsTheVersionSourceOfSnapshotSegments(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t)})
	rig.flags[segFlagsObject] = []byte(segFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segHeaderYAML +
		"  - name: beta\n    members: [alice]\n" +
		"  - name: snap-key\n    connection: audiences\n    mode: snapshot\n    version: {key: snap-version}\n" +
		"  - name: snap-none\n    connection: audiences\n    mode: snapshot\n" +
		"  - name: snap-value\n    connection: audiences\n    mode: snapshot\n    version: {value: v1}\n")}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, segFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	var got []model.SegmentVersionInfo

	for i := range info.Config.FlagSets {
		if info.Config.FlagSets[i].Name == setName {
			got = info.Config.FlagSets[i].Segments.DynamicStates.Snapshots
		}
	}

	assert.Equal(t, []model.SegmentVersionInfo{
		{Name: "snap-key", VersionSource: string(segmentruntime.VersionFromKey)},
		{Name: "snap-none"},
		{Name: "snap-value", VersionSource: string(segmentruntime.VersionFromValue)},
	}, got)
}
