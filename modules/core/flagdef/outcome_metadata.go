package flagdef

// maxSharedOutcomeEntries bounds the memory that the shared metadata of one flag keeps. The map of a named rule is the
// metadata of the flag plus the name of the rule, so a flag with R named rules and K own keys would keep R*(K+1)
// entries, unbounded in both (2.4 MB for one flag of 1000 rules and 50 keys). The maps are built only while that
// product is at most this many entries, which keeps at most about 25 KiB per flag (measured: 5 rules and 5 keys 2.2
// KiB, 5 rules and 12 keys 4 KiB; a one-entry map costs about 400 B). A larger flag shares the map of the flag for the
// answers that add nothing (default, disabled, error, unnamed rule) and builds the map of a named rule for each
// answer, which is what it cost before the maps were shared: no more memory kept than the flag itself, no slower than
// before. 64 covers a flag of ten rules with five keys, the usual size; it is no operator setting.
const maxSharedOutcomeEntries = 64

// OutcomeMetadata is the metadata of every answer that a flag can give, built once when the flag is validated (or built
// from its scheduled steps) instead of once for each evaluation. The maps are SHARED by every answer of the flag and
// are READ-ONLY: a caller that wants to add or delete a key copies the map first, and a caller that hands the map
// out to code that may write it (the library clients) copies it with [CloneMetadata].
type OutcomeMetadata struct {
	// base is the metadata of the flag itself: the answer of the default rule, of a disabled flag and of an error.
	base map[string]any
	// rules is the metadata of the answer of each rule, by the index of the rule (the metadata of the flag plus the name
	// of the rule; the metadata of the flag when the rule has no name). It is nil when the flag is over
	// [maxSharedOutcomeEntries]: only the rules without a name share then (base), read from the flag at the answer.
	rules []map[string]any
	// indexes holds the number of each rule at the position of the rule: an answer that a rule gave points into it
	// instead of allocating an integer of its own. Like the maps above it is SHARED and READ-ONLY.
	indexes []int
	// nested is true when the metadata holds an object or a list: nothing is shared then.
	nested bool
}

// buildOutcomeMetadata builds the shared metadata of the answers of the flag. A flag whose metadata holds an object or
// a list shares nothing: the answers that carry it keep copying it as they did, so the containers inside are not
// shared more than they were. A flag that was not validated has none either and builds its answers one by one.
func (f *InternalFlag) buildOutcomeMetadata() {
	base := f.GetMetadata()
	out := &OutcomeMetadata{base: base}
	f.outcomes = out

	out.indexes = make([]int, len(f.GetRules()))
	for i := range out.indexes {
		out.indexes[i] = i
	}

	if holdsContainers(base) {
		out.nested = true

		return
	}

	rules := f.GetRules()
	named := 0

	for i := range rules {
		if hasRuleName(rules[i].Name) {
			named++
		}
	}

	if named*(len(base)+1) > maxSharedOutcomeEntries {
		return
	}

	out.rules = make([]map[string]any, len(rules))

	for i := range rules {
		if hasRuleName(rules[i].Name) {
			out.rules[i] = constructMetadata(base, rules[i].Name)
		} else {
			out.rules[i] = base
		}
	}
}

// ruleIndexPtr returns the pointer that an answer of the rule at index carries as its rule index: the shared, read-only
// one that was built with the flag when there is one (no allocation for the answer), else a new one.
func (f *InternalFlag) ruleIndexPtr(index int) *int {
	if out := f.outcomes; out != nil && index >= 0 && index < len(out.indexes) {
		return &out.indexes[index]
	}

	// a flag that was not validated: the integer is allocated here, on this path only
	own := index

	return &own
}

// hasRuleName is true for a rule that names its answers.
func hasRuleName(name *string) bool {
	return name != nil && *name != ""
}

// sharedAnswerMetadata returns the metadata that the flag shares with all its answers for the answer of the rule at
// ruleIndex (no rule when nil), and whether the flag has it. The caller does not write into the map.
func (f *InternalFlag) sharedAnswerMetadata(ruleIndex *int) (map[string]any, bool) {
	out := f.outcomes
	if out == nil || out.nested {
		return nil, false
	}

	if ruleIndex == nil {
		return out.base, true
	}

	i := *ruleIndex
	if out.rules != nil {
		if i >= 0 && i < len(out.rules) {
			return out.rules[i], true
		}

		return nil, false
	}

	if rules := f.GetRules(); i >= 0 && i < len(rules) && !hasRuleName(rules[i].Name) {
		return out.base, true
	}

	return nil, false
}

// baseMetadata returns the metadata of the flag for an answer that no rule gave (a disabled flag, an error): the map
// that the flag shares with its answers when it has it (true), else a copy that the answer owns (false).
func (f *InternalFlag) baseMetadata() (map[string]any, bool) {
	if out := f.outcomes; out != nil && !out.nested {
		return out.base, true
	}

	return CloneMetadata(f.GetMetadata()), false
}

// holdsFlagContainers is true when an answer's own map may hold the objects and lists of the flag (a flag that was not
// validated, or whose metadata holds containers): a library client deep copies such an answer.
func (f *InternalFlag) holdsFlagContainers() bool {
	if f.outcomes != nil {
		return f.outcomes.nested
	}

	return holdsContainers(f.GetMetadata())
}

// holdsContainers is true when a value of the metadata is an object or a list.
func holdsContainers(metadata map[string]any) bool {
	for _, val := range metadata {
		switch val.(type) {
		case map[string]any, map[any]any, []any:
			return true
		}
	}

	return false
}

// answerMetadataOf returns the metadata of the answer that the rule at ruleIndex (none when nil) of the flag gave. The
// flag is the one that was evaluated (cached, or the memoized flag that its scheduled steps made). The map is the
// shared one when the flag has it (shared), else a map that the answer owns; aliased tells that an owned map still
// holds the objects and lists of the flag.
func answerMetadataOf(
	cached, flag *InternalFlag, ruleIndex *int, ruleName *string,
) (map[string]any, bool, bool) {
	if sharedMeta, ok := flag.sharedAnswerMetadata(ruleIndex); ok {
		return sharedMeta, true, false
	}

	if flag == cached {
		return constructMetadata(flag.GetMetadata(), ruleName), false, flag.holdsFlagContainers()
	}

	return constructMetadata(flag.detachedMetadata(), ruleName), false, false
}
