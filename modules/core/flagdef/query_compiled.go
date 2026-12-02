package flagdef

import (
	jsonv2 "encoding/json/v2"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/nikunjycache"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// compiledQuery is the trimmed form, the format and the decoded JsonLogic rule of a raw query.
type compiledQuery struct {
	jsonLogic any
	// jlSeg is the compiled form of a JsonLogic query that has inSegment operations, nil otherwise.
	jlSeg *jlSegments
	// segErr is why the segment terms of the query are not valid, nil when they are (or there is none).
	segErr  error
	trimmed string
	format  QueryFormat
	// segments is true when the query may have segment terms: evaluating it takes the segment path.
	segments bool
}

// compiledQuery returns the compiled form of raw. The queries of the rules that were validated are kept with their
// rules; a query of a rule that was never validated is memoized per raw query by the Service, until Close.
func (s *Service) compiledQuery(raw string) *compiledQuery {
	// the queries of the rules that were validated are compiled already, and live with their rules
	if v, ok := s.queries.Load(raw); ok {
		return v
	}

	if v, ok := loadPtr[compiledQuery](&s.compiled, raw); ok {
		return v
	}

	compiled := newCompiledQuery(raw)

	s.compilations.Add(1)

	actual, _ := s.compiled.LoadOrStore(raw, compiled)

	return ptrOr(actual, compiled)
}

// newCompiledQuery compiles raw without memoizing it: the validation of a flag compiles the queries it checks with
// it, so that a query that is replaced by a reload does not stay in the Service.
func newCompiledQuery(raw string) *compiledQuery {
	format := queryFormatOf(raw)
	trimmed := trimmedQueryOf(raw, format)

	compiled := &compiledQuery{trimmed: trimmed, format: format}
	if compiled.format == JSONLogicQueryFormat {
		var rule any
		if jsonv2.Unmarshal([]byte(compiled.trimmed), &rule, jsonkit.Lenient()) == nil {
			compiled.jsonLogic = rule
			compiled.jlSeg, compiled.segErr = compileJSONLogicSegments(rule)
			compiled.segments = compiled.jlSeg != nil
		}
	} else {
		compiled.segments = strings.Contains(trimmed, "segment") && parser.HasSegmentCall(trimmed)
	}

	return compiled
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
