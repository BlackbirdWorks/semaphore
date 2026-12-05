package flagdef

import (
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// resolveQuery returns the compiled form of raw, with the evaluator of a nikunjy query that the validation found
// (nil when it did not). A text that is not kept by a validated flag is compiled and memoized by the Service.
func (s *Service) resolveQuery(raw string, evaluator *parser.Evaluator) *ResolvedQuery {
	compiled, ok := s.queries.Load(raw)
	if !ok {
		compiled = s.compiledQuery(raw)
	}

	if compiled.format != NikunjyQueryFormat || compiled.trimmed == "" {
		return compiled
	}

	if evaluator == nil {
		// a query that does not parse stays without an evaluator: the evaluation reports it, as it does for any rule
		parsed, err := s.nikunjy.Get(compiled.trimmed)
		if err != nil {
			return compiled
		}

		evaluator = parsed
	}

	// the first evaluator of a text stays: the others are parses of the same text
	compiled.evaluator.CompareAndSwap(nil, evaluator)

	return compiled
}

// resolve keeps the resolved query on the rule, unless it holds the one of its text already.
func (r *Rule) resolve(svc *Service, evaluator *parser.Evaluator) {
	if r.IsDisable() || r.Query == nil {
		return
	}

	raw := *r.Query
	if res := r.Resolved; res != nil && res.raw == raw && (evaluator == nil || res.evaluator.Load() != nil) {
		return
	}

	r.Resolved = svc.resolveQuery(raw, evaluator)
}

// resolveRules resolves the queries of the rules of the flag, evaluators being the ones that the validation found
// (nil when there is none).
func (f *InternalFlag) resolveRules(svc *Service, evaluators []*parser.Evaluator) {
	if f.Rules == nil {
		return
	}

	for i := range *f.Rules {
		var evaluator *parser.Evaluator
		if i < len(evaluators) {
			evaluator = evaluators[i]
		}

		(*f.Rules)[i].resolve(svc, evaluator)
	}
}

// evaluateResolved evaluates the query of the rule through what was resolved.
func (r *Rule) evaluateResolved(res *ResolvedQuery, queryCtx *queryContext) bool {
	if ev := res.evaluator.Load(); ev != nil {
		if ev.HasSegments() {
			return r.evaluateNikunjySegments(ev, res.trimmed, queryCtx)
		}

		return evaluateNikunjy(ev, res.trimmed, queryCtx)
	}

	if res.segments {
		return r.evaluateSegments(res, queryCtx)
	}

	return evaluateRule(res, queryCtx)
}
