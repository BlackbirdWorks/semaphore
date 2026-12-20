package flagdef

import "maps"

// MetadataInProcessRefused is the metadata key of a flag that the configuration route refuses to hand to an
// in-process provider: its value is the reason.
const MetadataInProcessRefused = "semaphore_in_process_refused"

// RefusedInProcess returns the flag as the configuration route serves it when a provider that evaluates in its own
// process could answer it differently from the relay: the flag is disabled (the application gets its code default and
// the reason DISABLED), its rules are left out, and its metadata names the reason under MetadataInProcessRefused. The
// flag it is called on is not changed.
func (f *InternalFlag) RefusedInProcess(reason string) *InternalFlag {
	refused := *f
	refused.Disable = new(true)
	refused.Rules = nil
	refused.Experimentation = nil
	refused.Scheduled = nil

	metadata := map[string]any{}
	if f.Metadata != nil {
		maps.Copy(metadata, *f.Metadata)
	}

	metadata[MetadataInProcessRefused] = reason
	refused.Metadata = &metadata

	return &refused
}

// SegmentRefusal is the reason of a flag whose rules use segments: the evaluator of an in-process provider has no
// segment function, so a rule that names one is never a match there.
const SegmentRefusal = "the flag uses segments, which an in-process provider cannot evaluate; evaluate it on the relay"

// InProcessFormer is a flag that a change notice carries in another form for an in-process provider: a flag whose
// rules use segments is shown in its refused form (see [InternalFlag.RefusedInProcess]), as the configuration route
// serves it. It tells false for a flag that is shown as it is.
type InProcessFormer interface {
	InProcessForm() (*InternalFlag, bool)
}

// ServedRefused returns the flag as the configuration route serves a flag that uses segments: the default of the
// tracking of events applied, then refused for [SegmentRefusal]. The configuration body and the change notice both
// call it, so the two cannot differ. The flag it is called on is not changed.
func (f *InternalFlag) ServedRefused() *InternalFlag {
	return f.WithDefaultTracking().RefusedInProcess(SegmentRefusal)
}

// WithDefaultTracking returns the flag with the tracking of events on when the flag does not say whether it tracks
// them, as the configuration route serves it; a flag that says it is returned as it is.
func (f *InternalFlag) WithDefaultTracking() *InternalFlag {
	if f.TrackEvents != nil {
		return f
	}

	tracked := *f
	tracked.TrackEvents = new(true)

	return &tracked
}
