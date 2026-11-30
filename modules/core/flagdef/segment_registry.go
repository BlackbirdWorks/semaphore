package flagdef

import (
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/queryregistry"
)

// retainSegmentQueries compiles the segment queries of the enabled rules and keeps them in the Service until rules
// is garbage collected, so that the first evaluation after a load compiles nothing. A query that is not kept here (a
// scheduled step brings it, or the rule was never validated) is compiled and memoized by the Service when it is
// first evaluated.
func retainSegmentQueries(registry *queryregistry.Registry[compiledQuery], rules *[]Rule) {
	queryregistry.Retain(registry, rules, segmentQueryOf, compileSegmentQuery)
}

// segmentQueryOf is the query of a rule that may have a segment term, false for the other rules.
func segmentQueryOf(rule *Rule) (string, bool) {
	if rule.IsDisable() || rule.Query == nil || !mayHaveSegments(*rule.Query) {
		return "", false
	}

	return *rule.Query, true
}

// compileSegmentQuery compiles a query, and keeps it when its segment terms are valid.
func compileSegmentQuery(raw string) (*compiledQuery, bool) {
	compiled := newCompiledQuery(raw)

	return compiled, compiled.segments && compiled.segErr == nil
}

// mayHaveSegments is a cheap test of a query text before it is compiled: it names segment() or inSegment, in the
// text or, for a JsonLogic query that writes a character as a JSON escape (for example "\u0069nSegment"), in the
// decoded document. The compile decides; this only skips the queries that cannot have a segment term.
func mayHaveSegments(raw string) bool {
	return strings.Contains(raw, "segment") || strings.Contains(raw, opInSegment) || strings.Contains(raw, `\u`)
}
