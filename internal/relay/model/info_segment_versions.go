package model

import "time"

// SegmentVersionInfo is where the version of one snapshot segment comes from: the version key or the version value of
// its definition, or the metadata that the segment writer (the SDK) records when the definition declares none. A
// segment with no version is read in full at every refresh and has no source.
type SegmentVersionInfo struct {
	// Name is the name of the segment.
	Name string `json:"name"`
	// VersionSource is "key", "value" or "sdk".
	VersionSource string `json:"versionSource,omitempty"`
	// SDK is the metadata as the relay last read it; left out when the segment has none.
	SDK SegmentSDKMetaInfo `json:"sdk,omitzero"`
}

// SegmentSDKMetaInfo is the metadata of the segment writer as the relay last read it. It holds no member and no key.
type SegmentSDKMetaInfo struct {
	// UpdatedAt is the time of the last change, in UTC.
	UpdatedAt time.Time `json:"updatedAt"`
	// Members is the number of members after the last change; left out when the writer did not count them.
	Members *int64 `json:"members,omitempty"`
	// Version is the counter of the changes of the writer.
	Version int64 `json:"version"`
	// Pending is true while the writer has begun a change that it has not announced.
	Pending bool `json:"pending,omitempty"`
}
