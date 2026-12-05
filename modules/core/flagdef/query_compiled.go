package flagdef

import (
	"strings"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/nikunjycache"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// ResolvedQuery is the compiled form of the text of a query: its trimmed form, its format, the decoded JsonLogic rule
// or the evaluator of the nikunjy query. A Rule keeps the one of its query (Rule.Resolved) once its flag is validated,
// so evaluating the rule looks nothing up by the text of the query, and the rules that share a text share it.
//
// It is derived data, like Rule.QueryHash: it is never read from or written to a configuration. It is exported only
// because the notifier compares flags with cmp.Equal, which rejects unexported fields. It is immutable but for the
// evaluator, which is set at most once, and safe for concurrent use: the evaluator compiles its rule once and keeps no
// state per evaluation.
type ResolvedQuery struct {
	jsonLogic any
	// evaluator is the parsed nikunjy query, set when a flag that uses the text is validated. It is nil for a JsonLogic
	// query, for an empty one, and until the text is validated.
	evaluator atomic.Pointer[parser.Evaluator]
	// raw is the text that was compiled: a rule whose query was replaced afterwards does not use this one.
	raw string
	// jlSeg is the compiled form of a JsonLogic query that has inSegment operations, nil otherwise.
	jlSeg   *jlSegments
	trimmed string
	format  QueryFormat
	// segments is true when the query may have segment terms: evaluating it takes the segment path.
	segments bool
}

// compiledQuery returns the compiled form of raw. The queries of the rules that were validated are kept with their
// rules; a query of a rule that was never validated is memoized per raw query by the Service, until Close.
func (s *Service) compiledQuery(raw string) *ResolvedQuery {
	// the queries of the rules that were validated are compiled already, and live with their rules
	if v, ok := s.queries.Load(raw); ok {
		return v
	}

	if v, ok := loadPtr[ResolvedQuery](&s.compiled, raw); ok {
		return v
	}

	compiled := newCompiledQuery(raw)

	s.compilations.Add(1)

	actual, _ := s.compiled.LoadOrStore(raw, compiled)

	return ptrOr(actual, compiled)
}

// newCompiledQuery compiles raw without memoizing it: the validation of a flag compiles the queries it checks with
// it, so that a query that is replaced by a reload does not stay in the Service.
func newCompiledQuery(raw string) *ResolvedQuery {
	compiled, _ := compileQuery(raw)

	return compiled
}

// compileQuery is newCompiledQuery that also returns why the segment terms of a JsonLogic query are not valid, nil
// when they are (or there is none). The reason is not kept with the query: it is only read by the validation.
func compileQuery(raw string) (*ResolvedQuery, error) {
	var segErr error

	format := queryFormatOf(raw)
	trimmed := trimmedQueryOf(raw, format)

	compiled := &ResolvedQuery{raw: raw, trimmed: trimmed, format: format}
	if compiled.format == JSONLogicQueryFormat {
		var rule any
		if jsonkit.Unmarshal([]byte(compiled.trimmed), &rule) == nil {
			compiled.jsonLogic = rule
			compiled.jlSeg, segErr = compileJSONLogicSegments(rule)
			compiled.segments = compiled.jlSeg != nil
		}
	} else {
		compiled.segments = strings.Contains(trimmed, "segment") && parser.HasSegmentCall(trimmed)
	}

	return compiled, segErr
}

// ruleAccess is how the cache of the nikunjy evaluators reads a rule.
func ruleAccess() nikunjycache.Access[Rule] {
	return nikunjycache.Access[Rule]{
		Enabled:   func(r *Rule) bool { return !r.IsDisable() },
		Query:     func(r *Rule) *string { return r.Query },
		Hash:      func(r *Rule) *uint64 { return &r.QueryHash },
		IsNikunjy: func(raw string) bool { return queryFormatOf(raw) == NikunjyQueryFormat },
	}
}

// Equal makes the notifier ignore the resolved query: it is derived from Rule.Query, which is compared.
func (*ResolvedQuery) Equal(*ResolvedQuery) bool { return true }
