package segmentruntime

import (
	"time"
)

// VersionSource says where the version of a snapshot segment comes from.
type VersionSource string

const (
	// VersionFromKey is the version key of the definition.
	VersionFromKey VersionSource = "key"
	// VersionFromSDK is the metadata that the segment writer (the SDK) records: the definition declares no version.
	VersionFromSDK VersionSource = "sdk"
)

// SDKMetaStatus is the metadata of the segment writer as the relay last read it.
type SDKMetaStatus struct {
	// UpdatedAt is the time of the last change, in UTC; absent while the segment is written for the first time.
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
	// Members is the number of members after the last change; absent when the writer did not count them.
	Members *int64 `json:"members,omitempty"`
	// Version is the counter of the changes.
	Version int64 `json:"version"`
	// Pending is true while the writer has begun a change that it has not announced.
	Pending bool `json:"pending,omitempty"`
	// Stale is true while the last read of the metadata failed: the fields are the last good read.
	Stale bool `json:"stale,omitempty"`
}

// SnapshotStatus is where the version of one snapshot segment comes from and what the relay saw of the writer.
type SnapshotStatus struct {
	// VersionSource is where the version in use comes from: "key" is the version key of the definition, "sdk" the metadata
	// of the writer, empty when nothing tells a change and the segment is read in full at every refresh (a definition
	// with only a version value, which a snapshot segment does not use; no metadata; a segment written for the first
	// time).
	VersionSource VersionSource `json:"versionSource,omitempty"`
	// SDK is the metadata as the relay read it, the zero value (left out) when the segment has none (a segment written
	// by hand) or the definition declares its own version.
	SDK SDKMetaStatus `json:"sdk,omitzero"`
}

// snapshotStatus is the state of one snapshot segment of the binding.
func (b *segBinding) snapshotStatus(name string) SnapshotStatus {
	source := b.sources[name]
	if source != VersionFromSDK {
		return SnapshotStatus{VersionSource: source}
	}

	meta, ok := b.meta.MetaOf(name)
	if !ok {
		return SnapshotStatus{}
	}

	status := SDKMetaStatus{
		UpdatedAt: meta.UpdatedAt.UTC(),
		Version:   meta.Version,
		Pending:   meta.Pending,
		Stale:     meta.Stale,
	}
	if meta.HasMembers {
		status.Members = &meta.Members
	}

	if !meta.HasVersion() {
		return SnapshotStatus{SDK: status} // written for the first time: pulled at every refresh until it is announced
	}

	return SnapshotStatus{VersionSource: VersionFromSDK, SDK: status}
}

// SnapshotStatus returns the state of each served snapshot segment of the view, nil when it has none. It calls no
// store.
func (v *View) SnapshotStatus() map[string]SnapshotStatus {
	if v == nil {
		return nil
	}

	var out map[string]SnapshotStatus

	for _, group := range v.groups {
		for _, name := range group.snapshots {
			if out == nil {
				out = map[string]SnapshotStatus{}
			}

			out[name] = group.bind.snapshotStatus(name)
		}
	}

	return out
}

// lookupSource is where the version of a lookup segment comes from: the metadata of the writer when it follows it, the
// declared key when the definition has one, empty for none.
func (b *segBinding) lookupSource(name string) VersionSource {
	if source := b.sources[name]; source != "" {
		return source
	}

	if b.versionKeys[name] {
		return VersionFromKey
	}

	return ""
}
