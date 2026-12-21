package flagruntime

import (
	jsonv2 "encoding/json/v2"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// PreTag is what a bulk evaluation needs of a flag set to tag its answer before it evaluates a flag: the fields that
// say which content and which evaluation environment the answer is made from. Two flag sets with the same PreTag give
// the same answer to the same request, as long as every flag of the request is [FlagSet.PreTaggable].
type PreTag struct {
	// Name is the name of the flag set.
	Name string
	// State is the state of the flag set (a pending flag set serves no flag).
	State SetState
	// Content is [FlagSet.Hash] (the hash of the flags and of the segments they use) for the evaluation of every flag,
	// and for the evaluation of a list of flags a hash of the list and of those flags alone: a change to another flag
	// does not change it.
	Content uint64
	// Enrichment is the hash of the evaluation context enrichment that the evaluator merges into every evaluation of
	// the flag set (the environment included).
	Enrichment uint64
	// Flags is the number of flags of the flag set for the evaluation of every flag, zero for a list of flags.
	Flags int
}

// preTagTable is, for a flag set, the flags whose answer can not be known from the flag set and the request alone.
type preTagTable struct {
	// never holds the keys of the flags that are never pre-taggable; nil when every flag is.
	never map[string]struct{}
}

// preTagTable returns the table of the flag set, computed once: a flag set is immutable.
func (f *FlagSet) preTagTable() *preTagTable {
	f.preTagOnce.Do(func() {
		table := &preTagTable{}

		for key, flag := range f.Flags {
			use := f.uses[key]
			if neverPreTaggable(flag, &use) {
				if table.never == nil {
					table.never = make(map[string]struct{})
				}

				table.never[key] = struct{}{}
			}
		}

		f.preTags = table
	})

	return f.preTags
}

// neverPreTaggable decides, from the definition of a flag alone, that its answer can change without a new flag set, or
// that it can not be known before the evaluation. The decision is conservative: a flag is pre-taggable only when its
// answer is a pure function of the flag set and of the request context.
//   - a scheduled rollout or an experimentation: the answer depends on the date of the evaluation;
//   - a rule or the default rule with a progressive rollout: the answer depends on the date of the evaluation;
//   - a segment that is not a static file segment, or that no source defines: the members live in a store, or the
//     evaluation reports a segment status, and the answer depends on the health of the store.
func neverPreTaggable(flag *flagdef.InternalFlag, use *segUse) bool {
	if flag == nil || flag.Scheduled != nil || flag.Experimentation != nil {
		return true
	}

	if use.dynamic || use.unresolved || len(use.missing) > 0 {
		return true
	}

	if flag.DefaultRule != nil && flag.DefaultRule.ProgressiveRollout != nil {
		return true
	}

	for i := range flag.GetRules() {
		if flag.GetRules()[i].ProgressiveRollout != nil {
			return true
		}
	}

	return false
}

// PreTaggable reports whether every flag that a bulk evaluation of keys evaluates is pre-taggable: keys are the
// requested flags, every flag of the flag set when there are none. A key that the flag set does not hold is not
// evaluated, so it does not count. It does not allocate. A nil flag set is not pre-taggable.
func (f *FlagSet) PreTaggable(keys []string) bool {
	if f == nil {
		return false
	}

	never := f.preTagTable().never
	if len(never) == 0 {
		return true
	}

	if len(keys) == 0 {
		return false
	}

	for _, key := range keys {
		if _, blocked := never[key]; blocked {
			return false
		}
	}

	return true
}

// PreTag returns what the bulk evaluation of keys in the flag set is tagged with, and whether it can be tagged before
// it runs: every flag it evaluates is pre-taggable and the enrichment of the evaluator can be hashed. It does not
// allocate.
func (e *Evaluator) PreTag(set *FlagSet, keys []string) (PreTag, bool) {
	if !set.PreTaggable(keys) {
		return PreTag{}, false
	}

	enr := e.enrichmentFor(set)
	if !enr.hashable {
		return PreTag{}, false
	}

	tag := PreTag{Name: set.Name, State: set.State, Content: set.Hash, Enrichment: enr.id, Flags: len(set.Flags)}
	if len(keys) == 0 {
		return tag, true
	}

	// a list of flags: the answer is made of these flags alone
	memo := set.changeMemo()
	if memo.err != nil {
		return PreTag{}, false
	}

	tag.Content, tag.Flags = listContent(memo.sums, keys), 0

	return tag, true
}

// listContent hashes the list of flags and the content of each flag of the flag set that is in it: a name that the flag
// set does not hold is part of the hash as absent, so adding the flag changes it.
func listContent(sums map[string]uint64, keys []string) uint64 {
	content := fnvOffset

	for _, key := range keys {
		content = mixString(content, key)

		if sum, found := sums[key]; found {
			content = mixUint(mixUint(content, 1), sum)
		} else {
			content = mixUint(content, 0)
		}
	}

	return content
}

// hashEnrichment hashes the enrichment the evaluations merge into their context, in its canonical JSON form (the keys
// of an object are sorted). A value that has no JSON form makes the enrichment not hashable.
func hashEnrichment(values map[string]any) (uint64, bool) {
	data, err := jsonv2.Marshal(values, jsonkit.Wire())
	if err != nil {
		return 0, false
	}

	return hashBytes(data), true
}
