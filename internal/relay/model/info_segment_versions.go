package model

import (
	"time"
)

// SegmentVersionInfo is where the version of one snapshot segment comes from: the version key of its definition, or the
// metadata that the segment writer (the SDK) records when the definition declares none. A segment that nothing versions
// (including one that declares only a version value, which a snapshot segment does not use) is read in full at every
// refresh and has no source.
type SegmentVersionInfo struct {
	// Name is the name of the segment.
	Name string `json:"name"`
	// VersionSource is "key" or "sdk".
	VersionSource string `json:"versionSource,omitempty"`
	// SDK is the metadata as the relay last read it; left out when the segment has none.
	SDK SegmentSDKMetaInfo `json:"sdk,omitzero"`
}

// SegmentSettingMismatch reports one writer setting hint that differs from the relay's own configuration.
type SegmentSettingMismatch struct {
	Field  string `json:"field"`
	Writer string `json:"writer"`
	Relay  string `json:"relay"`
}

// SegmentSDKMetaInfo is the metadata of the segment writer as the relay last read it. It holds no member and no key.
type SegmentSDKMetaInfo struct {
	// UpdatedAt is the time of the last change, in UTC; left out while the segment is written for the first time.
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
	// Members is the number of members after the last change; left out when the writer did not count them.
	Members *int64 `json:"members,omitempty"`
	// Format is the metadata format version label (digits or "invalid").
	Format string `json:"format,omitempty"`
	// Mismatches lists writer setting hints that differ from the relay's own configuration.
	Mismatches []SegmentSettingMismatch `json:"mismatches,omitempty"`
	// Version is the counter of the changes of the writer.
	Version int64 `json:"version"`
	// Pending is true while the writer has begun a change that it has not announced.
	Pending bool `json:"pending,omitempty"`
	// Stale is true while the last read of the metadata failed: the fields are the last good read, not the store.
	Stale bool `json:"stale,omitempty"`
	// FormatUnsupported is true when the stored metadata specifies a format that the relay does not support.
	FormatUnsupported bool `json:"formatUnsupported,omitempty"`
}
