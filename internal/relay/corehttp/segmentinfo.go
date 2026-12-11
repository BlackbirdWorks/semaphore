package corehttp

import (
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
)

// addSegmentInfo adds the live state of the dynamic segments to the info of the configuration: the state of each
// store, and for each flag set the served segments by health. No store is called.
func addSegmentInfo(info *model.ConfigInfo, segments *relaycore.SegmentsStatus) {
	for _, store := range segments.Stores {
		entry := model.SegmentStoreInfo{Name: store.Name, Kind: store.Kind, State: store.State}

		if store.Accelerator != nil && store.Accelerator.Configured {
			entry.Accelerator = &model.SegmentAcceleratorInfo{
				State: store.Accelerator.State, LastFailure: store.Accelerator.LastFailure,
				LastFailureAt: store.Accelerator.FailedAt, Failures: store.Accelerator.Failures,
				Requests: store.Accelerator.Requests, BypassedLookups: store.Accelerator.Bypassed,
			}
		}

		info.SegmentStores = append(info.SegmentStores, entry)
	}

	if segments.Bindings.Live > 0 {
		bindings := &model.SegmentBindingsInfo{Live: segments.Bindings.Live}

		for _, conn := range segments.Bindings.Connections {
			bindings.Snapshots = append(bindings.Snapshots, model.SegmentSnapshotInfo{
				Connection: conn.Connection, Loaded: conn.Loaded, Stale: conn.Stale, Missing: conn.Missing,
				NeverLoaded: conn.NeverLoaded, Members: conn.Members,
			})
		}

		info.SegmentBindings = bindings
	}

	for i := range info.FlagSets {
		set := &info.FlagSets[i]

		health, ok := segments.Sets[set.Name]
		if !ok || set.Segments == nil || set.Segments.DynamicStates == nil {
			continue
		}

		set.Segments.DynamicStates.Healthy, set.Segments.DynamicStates.StoreError = health.Healthy, health.StoreError
		set.Segments.DynamicStates.Snapshots = snapshotVersions(health.Snapshots)
	}
}

// snapshotVersions is where the version of each snapshot segment comes from, sorted by name.
func snapshotVersions(snapshots map[string]segmentruntime.SnapshotStatus) []model.SegmentVersionInfo {
	if len(snapshots) == 0 {
		return nil
	}

	out := make([]model.SegmentVersionInfo, 0, len(snapshots))

	for _, name := range slices.Sorted(maps.Keys(snapshots)) {
		status := snapshots[name]
		out = append(out, model.SegmentVersionInfo{
			Name: name, VersionSource: string(status.VersionSource),
			SDK: model.SegmentSDKMetaInfo{
				UpdatedAt: status.SDK.UpdatedAt, Members: status.SDK.Members, Version: status.SDK.Version,
				Pending: status.SDK.Pending, Stale: status.SDK.Stale,
			},
		})
	}

	return out
}
