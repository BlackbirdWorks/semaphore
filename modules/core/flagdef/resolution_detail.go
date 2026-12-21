package flagdef

import (
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// ResolutionDetails is the object used to manipulate the data internally, it allows to retrieve
// the details of your evaluation.
type ResolutionDetails struct {
	// RuleIndex indicates which rules applied. For a validated flag it points into a table that the flag shares with all
	// its answers: it is READ-ONLY, write through it and every later answer of the rule changes. Copy the number
	// before changing it.
	RuleIndex *int
	// RuleName (optional) is the name of the associated rule if we have one
	RuleName *string
	// Metadata is a field containing information about your flag such as an issue tracker link, a description, etc ...
	// It is nil when the flag has no metadata and the evaluation has no named rule: create a map before adding keys.
	// It is never the map of the flag: the map belongs to the caller, who can add, change and delete keys in it
	// (the cacheable keys of the OFREP responses are added so) without changing the flag or racing with the other
	// evaluations. On the disabled and error paths, and for a scheduled flag, the nested objects and arrays are
	// copies too; on the other paths they are the ones of the flag and must be treated as read-only.
	Metadata map[string]any
	// Variant indicates the name of the variant used when evaluating the flag
	Variant string
	// Reason indicates the reason of the decision
	Reason ResolutionReason
	// ErrorCode indicates the error code for this evaluation
	ErrorCode ErrorCode
	// ErrorMessage gives more information about the error
	ErrorMessage string
	// Version is the version of the flag that answered, after the scheduled steps that are due were applied. It is
	// valid only when VersionSet is true.
	Version string
	// SegmentStatus is the health of the segment lookups of the evaluation, StatusNone when no rule looked a
	// segment up. A value that depended on a segment lookup is never Cacheable.
	SegmentStatus segment.Status
	// Cacheable is set to true if an SDK/provider can cache the value locally.
	Cacheable bool
	// TrackEvents is the trackEvents setting of the flag that answered, after the scheduled steps that are due were
	// applied. It is valid only when TrackEventsSet is true.
	TrackEvents bool
	// TrackEventsSet is true when TrackEvents holds the effective setting. A zero ResolutionDetails (a mock) leaves it
	// false, and the caller reads the setting of the flag.
	TrackEventsSet bool
	// VersionSet is true when Version holds the effective version, see TrackEventsSet.
	VersionSet bool
	// MetadataShared is true when Metadata is the map that the flag shares with all its answers (built when the flag
	// was validated): it is read-only and holds no object or list, so a caller that hands it out copies it with
	// [CloneSharedMetadata]. When it is false the map belongs to this answer already.
	MetadataShared bool
	// MetadataAliased is true when Metadata is a map of this answer that still holds the objects and lists of the flag
	// (a flag whose metadata holds some): a caller that hands it out copies it with [CloneMetadata].
	MetadataAliased bool
}

// OwnedMetadata returns the metadata of the answer as a map that the caller may keep and change: a copy of the map that
// the flag shares (one allocation), a deep copy of a map that still holds the containers of the flag, else the map of
// the answer itself.
func (r *ResolutionDetails) OwnedMetadata() map[string]any {
	switch {
	case r.MetadataShared:
		return CloneSharedMetadata(r.Metadata)
	case r.MetadataAliased:
		return CloneMetadata(r.Metadata)
	default:
		return r.Metadata
	}
}

// EffectiveTrackEvents returns the trackEvents setting of the answer, or fallback (the setting of the flag) when the
// answer does not carry one.
func (r *ResolutionDetails) EffectiveTrackEvents(fallback bool) bool {
	if r.TrackEventsSet {
		return r.TrackEvents
	}

	return fallback
}

// EffectiveVersion returns the version of the answer, or fallback (the version of the flag) when the answer does not
// carry one.
func (r *ResolutionDetails) EffectiveVersion(fallback string) string {
	if r.VersionSet {
		return r.Version
	}

	return fallback
}
