package flagdef

import "maps"

// OutcomeMetadata is the metadata of every answer that a flag can give, built once when the flag is validated (or built
// from its scheduled steps) instead of once for each evaluation. The maps are SHARED by every answer of the flag and
// are READ-ONLY: a caller that wants to add or delete a key copies the map first, and a caller that hands the map
// out to code that may write it (the library clients) copies it with [CloneMetadata].
type OutcomeMetadata struct {
	// base is the metadata of the flag itself: the answer of the default rule, of a disabled flag and of an error.
	base map[string]any
	// rules is the metadata of the answer of each rule, by the index of the rule: the metadata of the flag plus the
	// name of the rule. A rule without a name answers with base.
	rules []map[string]any
}

// buildOutcomeMetadata builds the shared metadata of the answers of the flag. A flag whose metadata holds an object or
// a list gets none: the answers that carry it keep copying it as they did, so the containers inside are not shared
// more than they were. A flag that was not validated has none either and builds its answers one by one.
func (f *InternalFlag) buildOutcomeMetadata() {
	f.Outcomes = nil

	base := f.GetMetadata()
	for _, val := range base {
		switch val.(type) {
		case map[string]any, map[any]any, []any:
			return
		}
	}

	out := &OutcomeMetadata{base: base, rules: make([]map[string]any, len(f.GetRules()))}

	for i := range f.GetRules() {
		name := f.GetRules()[i].Name
		if name == nil || *name == "" {
			out.rules[i] = base

			continue
		}

		withName := make(map[string]any, len(base)+1)
		maps.Copy(withName, base)
		withName[EvaluatedRuleNameKey] = *name
		out.rules[i] = withName
	}

	f.Outcomes = out
}

// sharedAnswerMetadata returns the metadata that the flag shares with all its answers for the answer of the rule at
// ruleIndex (no rule when nil), and whether the flag has it. The caller does not write into the map.
func (f *InternalFlag) sharedAnswerMetadata(ruleIndex *int) (map[string]any, bool) {
	out := f.Outcomes
	if out == nil {
		return nil, false
	}

	if ruleIndex == nil {
		return out.base, true
	}

	if i := *ruleIndex; i >= 0 && i < len(out.rules) {
		return out.rules[i], true
	}

	return nil, false
}

// baseMetadata returns the metadata of the flag for an answer that no rule gave (a disabled flag, an error): the map
// that the flag shares with its answers when it has it (true), else a copy that the answer owns (false).
func (f *InternalFlag) baseMetadata() (map[string]any, bool) {
	if out := f.Outcomes; out != nil {
		return out.base, true
	}

	return CloneMetadata(f.GetMetadata()), false
}

// Equal makes the notifier ignore the outcome metadata: it is derived from the metadata and the rules of the flag,
// which are compared.
func (*OutcomeMetadata) Equal(*OutcomeMetadata) bool { return true }

// answerMetadataOf returns the metadata of the answer that the rule at ruleIndex (none when nil) of the flag gave. The
// flag is the one that was evaluated (f, or the memoized flag that its scheduled steps made). The map is the shared one
// when the flag has it (true), else a map that the answer owns (false).
func answerMetadataOf(f, flag *InternalFlag, ruleIndex *int, ruleName *string) (map[string]any, bool) {
	if shared, ok := flag.sharedAnswerMetadata(ruleIndex); ok {
		return shared, true
	}

	if flag == f {
		return constructMetadata(flag.GetMetadata(), ruleName), false
	}

	return constructMetadata(flag.detachedMetadata(), ruleName), false
}
