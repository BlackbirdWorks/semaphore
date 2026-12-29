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

		for _, seg := range segments.Bindings.Lookups {
			breaker := model.SegmentBreakerInfo{Enabled: seg.BreakerFailures > 0, Failures: seg.BreakerFailures}
			if breaker.Enabled {
				breaker.Cooldown = seg.BreakerCooldown.String()
			}

			bindings.Lookups = append(bindings.Lookups, model.SegmentLookupCacheInfo{
				Connection: seg.Connection, Name: seg.Name, Entries: seg.Entries, Breaker: breaker,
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
		set.Segments.DynamicStates.Lookups = lookupVersions(health.Lookups)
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
			SDK: sdkMetaInfo(&status.SDK),
		})
	}

	return out
}

func lookupVersions(lookups map[string]relaycore.SegmentLookupState) []model.SegmentVersionInfo {
	if len(lookups) == 0 {
		return nil
	}

	var out []model.SegmentVersionInfo

	for _, name := range slices.Sorted(maps.Keys(lookups)) {
		state := lookups[name]
		if !hasSDKMeta(&state.SDK) {
			continue
		}

		out = append(out, model.SegmentVersionInfo{
			Name: name, VersionSource: string(state.VersionSource),
			SDK: sdkMetaInfo(&state.SDK),
		})
	}

	return out
}

func hasSDKMeta(sdk *segmentruntime.SDKMetaStatus) bool {
	return sdk.Format != "" || sdk.FormatUnsupported || len(sdk.Mismatches) > 0 ||
		sdk.Pending || sdk.Stale || sdk.Version != 0 || !sdk.UpdatedAt.IsZero()
}

func sdkMetaInfo(sdk *segmentruntime.SDKMetaStatus) model.SegmentSDKMetaInfo {
	info := model.SegmentSDKMetaInfo{
		UpdatedAt:         sdk.UpdatedAt,
		Members:           sdk.Members,
		Version:           sdk.Version,
		Pending:           sdk.Pending,
		Stale:             sdk.Stale,
		Format:            sdk.Format,
		FormatUnsupported: sdk.FormatUnsupported,
	}

	if len(sdk.Mismatches) > 0 {
		info.Mismatches = make([]model.SegmentSettingMismatch, len(sdk.Mismatches))
		for i, mm := range sdk.Mismatches {
			info.Mismatches[i] = model.SegmentSettingMismatch{
				Field: mm.Field, Writer: mm.Writer, Relay: mm.Relay,
			}
		}
	}

	return info
}
