package flagdef

import (
	"maps"
	"strings"
)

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
func SegmentRefusal(names []string) string {
	return "the flag uses segments (" + strings.Join(names, ", ") + ") and needs remote evaluation"
}
