package segmentruntime

import (
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	// VersionFromKey is the version key of the definition.
	VersionFromKey VersionSource = "key"
	// VersionFromSDK is the metadata that the segment writer (the SDK) records: the definition declares no version.
	VersionFromSDK VersionSource = "sdk"
)

const maxMetaTokenLen = 32

// VersionSource says where the version of a snapshot segment comes from.
type VersionSource string

// SettingMismatch reports one writer setting hint that differs from the relay's own configuration.
// Mismatches are observability hints only and never alter evaluation answers.
type SettingMismatch struct {
	Field  string `json:"field"`
	Writer string `json:"writer"`
	Relay  string `json:"relay"`
}

// SDKMetaStatus is the metadata of the segment writer as the relay last read it.
type SDKMetaStatus struct {
	// UpdatedAt is the time of the last change, in UTC; absent while the segment is written for the first time.
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
	// Members is the number of members after the last change; absent when the writer did not count them.
	Members *int64 `json:"members,omitempty"`
	// Format is the metadata format version label (digits or "invalid").
	Format string `json:"format,omitempty"`
	// Mismatches lists writer setting hints that differ from the relay's own configuration.
	Mismatches []SettingMismatch `json:"mismatches,omitempty"`
	// Version is the counter of the changes.
	Version int64 `json:"version"`
	// Pending is true while the writer has begun a change that it has not announced.
	Pending bool `json:"pending,omitempty"`
	// Stale is true while the last read of the metadata failed: the fields are the last good read.
	Stale bool `json:"stale,omitempty"`
	// FormatUnsupported is true when the stored metadata specifies a format that the relay does not support.
	FormatUnsupported bool `json:"formatUnsupported,omitempty"`
}

// SnapshotStatus is where the version of one snapshot segment comes from and what the relay saw of the writer.
type SnapshotStatus struct {
	// VersionSource is where the version in use comes from: "key" is the version key of the definition, "sdk" the metadata
	// of the writer, empty when nothing tells a change and the segment is read in full at every refresh (a definition
	// with only a version value, which a snapshot segment does not use; no metadata; a segment written for the first
	// time).
	VersionSource VersionSource `json:"versionSource,omitempty"`
	// SDK is the metadata as the relay read it, the zero value (left out) when the segment has none (a segment written
	// by hand).
	SDK SDKMetaStatus `json:"sdk,omitzero"`
}

// sanitizeMetaToken returns s if it is a short ASCII identifier token ([a-zA-Z0-9_-]{1,32}); otherwise "invalid".
// It prevents echoing arbitrary store text into logs or /info.
func sanitizeMetaToken(raw string) string {
	if raw == "" || len(raw) > maxMetaTokenLen {
		return "invalid"
	}

	for i := range len(raw) {
		ch := raw[i]
		if (ch < 'a' || ch > 'z') && (ch < 'A' || ch > 'Z') && (ch < '0' || ch > '9') && ch != '_' && ch != '-' {
			return "invalid"
		}
	}

	return raw
}

func segmentMismatches(meta *segment.SDKMeta, exp segmentExpected) []SettingMismatch {
	var out []SettingMismatch

	if meta.Layout != "" && meta.Layout != exp.layout {
		out = append(out, SettingMismatch{
			Field: "layout", Writer: sanitizeMetaToken(meta.Layout), Relay: exp.layout,
		})
	}

	if meta.HasMaxIDBytes && meta.MaxIDBytes != exp.maxIDBytes {
		out = append(out, SettingMismatch{
			Field: "maxIdBytes", Writer: strconv.Itoa(meta.MaxIDBytes), Relay: strconv.Itoa(exp.maxIDBytes),
		})
	}

	if meta.Mode != "" && meta.Mode != exp.mode {
		out = append(out, SettingMismatch{
			Field: "mode", Writer: sanitizeMetaToken(meta.Mode), Relay: exp.mode,
		})
	}

	if meta.Normalize != "" && meta.Normalize != exp.normalize {
		out = append(out, SettingMismatch{
			Field: "normalize", Writer: sanitizeMetaToken(meta.Normalize), Relay: exp.normalize,
		})
	}

	return out
}

func mismatchSignature(mismatches []SettingMismatch) string {
	if len(mismatches) == 0 {
		return ""
	}

	parts := make([]string, len(mismatches))
	for i, mm := range mismatches {
		parts[i] = mm.Field + ":" + mm.Writer + "!=" + mm.Relay
	}

	return strings.Join(parts, ",")
}

func sdkMetaStatusOf(meta *segment.SDKMeta, exp segmentExpected) SDKMetaStatus {
	status := SDKMetaStatus{
		UpdatedAt:         meta.UpdatedAt.UTC(),
		Version:           meta.Version,
		Pending:           meta.Pending,
		Stale:             meta.Stale,
		Format:            meta.FormatLabel(),
		FormatUnsupported: meta.FormatUnsupported,
	}
	if meta.HasMembers {
		members := meta.Members
		status.Members = &members
	}

	if !meta.FormatUnsupported && meta.HasVersion() {
		status.Mismatches = segmentMismatches(meta, exp)
	}

	return status
}

// snapshotStatus is the state of one snapshot segment of the binding.
func (b *segBinding) snapshotStatus(name string) SnapshotStatus {
	source := b.sources[name]
	if b.meta == nil {
		return SnapshotStatus{VersionSource: source}
	}

	meta, ok := b.meta.MetaOf(name)
	if !ok {
		if source == VersionFromSDK {
			return SnapshotStatus{}
		}

		return SnapshotStatus{VersionSource: source}
	}

	status := sdkMetaStatusOf(&meta, b.expected[name])
	if source == VersionFromSDK && (!meta.HasVersion() || meta.FormatUnsupported) {
		return SnapshotStatus{SDK: status} // not usable as a version source
	}

	return SnapshotStatus{VersionSource: source, SDK: status}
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

// LookupSDKMeta returns the SDK metadata status of each served lookup segment that has metadata from the store.
// It calls no store.
func (v *View) LookupSDKMeta() map[string]SDKMetaStatus {
	if v == nil {
		return nil
	}

	var out map[string]SDKMetaStatus

	for _, group := range v.groups {
		if group.bind.meta == nil {
			continue
		}

		for _, name := range group.lookups {
			meta, ok := group.bind.meta.MetaOf(name)
			if !ok {
				continue
			}

			if out == nil {
				out = map[string]SDKMetaStatus{}
			}

			out[name] = sdkMetaStatusOf(&meta, group.bind.expected[name])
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
