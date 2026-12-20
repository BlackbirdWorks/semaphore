package flagdef

import (
	"maps"
)

// MetadataInProcessRefused is the metadata key of a flag that the configuration route refuses to hand to an
// in-process provider: its value is the reason.
const MetadataInProcessRefused = "semaphore_in_process_refused"

const (
	// SegmentKindGeneric is a segment whose members are in a file (a static set), and a name that no source defines.
	SegmentKindGeneric SegmentKind = iota
	// SegmentKindSnapshot is a segment whose members live in a store and are held in memory as a snapshot.
	SegmentKindSnapshot
	// SegmentKindLookup is a segment whose members live in a store and are asked for at each evaluation.
	SegmentKindLookup
)

// SegmentRefusal is the reason of a flag whose rules use segments (a static set or a segment that no source defines):
// the evaluator of an in-process provider has no segment function, so a rule that names one is never a match there.
const SegmentRefusal = "the flag uses segments, which an in-process provider cannot evaluate; evaluate it on the relay"

// SnapshotSegmentRefusal is the reason of a flag whose rules use a snapshot segment.
const SnapshotSegmentRefusal = "the flag uses a snapshot segment, which an in-process provider cannot evaluate; " +
	"evaluate it on the relay"

// LookupSegmentRefusal is the reason of a flag whose rules use a lookup segment.
const LookupSegmentRefusal = "the flag uses a lookup segment, which needs remote evaluation (an in-process " +
	"provider cannot ask the store); evaluate it on the relay"

// SegmentKind is the kind of segment that a flag uses, as far as the in-process refusal tells them apart: the reason
// a client reads says what is needed to evaluate the flag.
type SegmentKind uint8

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

// Refusal returns the reason of a flag that uses segments of this kind.
func (k SegmentKind) Refusal() string {
	switch k {
	case SegmentKindLookup:
		return LookupSegmentRefusal
	case SegmentKindSnapshot:
		return SnapshotSegmentRefusal
	case SegmentKindGeneric:
		return SegmentRefusal
	}

	return SegmentRefusal
}

// InProcessForm is the flag as it is shown in a change notice: a plain flag is shown as it is.
func (*InternalFlag) InProcessForm() (*InternalFlag, bool) { return nil, false }

// ServedRefused returns the flag as the configuration route serves a flag that uses segments: the default of the
// tracking of events applied, then refused for the reason of the kind of segments it uses (see [SegmentKind.Refusal]).
// The configuration body and the change notice both call it, so the two cannot differ. The flag it is called on is not
// changed.
func (f *InternalFlag) ServedRefused(kind SegmentKind) *InternalFlag {
	return f.ServedRefusedFor(kind.Refusal())
}

// ServedRefusedFor is [InternalFlag.ServedRefused] for any reason: the configuration route and the change notice serve
// a flag refused for a number outside the 32-bit range (see [InternalFlag.WideNumberRefusal]) the same way.
func (f *InternalFlag) ServedRefusedFor(reason string) *InternalFlag {
	return f.WithDefaultTracking().RefusedInProcess(reason)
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
