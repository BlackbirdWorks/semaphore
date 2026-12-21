package flagdef

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// intern returns the resolved query of raw that the Service interns, compiling it when no rule holds it.
func (s *Service) intern(raw string) *ResolvedQuery {
	if kept, ok := s.queries.Load(raw); ok {
		return kept
	}

	s.compilations.Add(1)

	return s.queries.Intern(raw, newCompiledQuery(raw))
}

// evaluatorOf returns the evaluator of a nikunjy query, parsed once for every resolved query.
func (s *Service) evaluatorOf(compiled *ResolvedQuery) (*parser.Evaluator, error) {
	if evaluator := compiled.evaluator.Load(); evaluator != nil {
		return evaluator, nil
	}

	evaluator, err := parser.NewEvaluator(compiled.trimmed)

	s.parsed.Add(1)

	if err != nil {
		return nil, fmt.Errorf("parsing the query: %w", err)
	}

	// the first evaluator of a text stays: the others are parses of the same text
	compiled.evaluator.CompareAndSwap(nil, evaluator)

	return compiled.evaluator.Load(), nil
}

// evaluatorOfResolved is the evaluator of a resolved query that may be nil.
func evaluatorOfResolved(compiled *ResolvedQuery) *parser.Evaluator {
	if compiled == nil {
		return nil
	}

	return compiled.evaluator.Load()
}

// validateNikunjy parses a nikunjy query and evaluates it on an empty context: that first evaluation also compiles the
// rule, so the first real evaluation does not pay for it. It returns the resolved query, with its evaluator.
func (s *Service) validateNikunjy(raw string) (*ResolvedQuery, error) {
	compiled := s.intern(raw)

	evaluator, err := s.evaluatorOf(compiled)
	if err != nil {
		return nil, fmt.Errorf("invalid query: %w", err)
	}

	if evaluator.HasSegments() {
		// the rule can only be evaluated with the segment states, and it was compiled by NewEvaluator
		return compiled, nil
	}

	_, processErr := evaluator.Process(map[string]any{})
	if processErr != nil {
		return nil, fmt.Errorf("invalid query: %w", processErr)
	}

	return compiled, nil
}

// resolveQuery returns the resolved query of raw, with the evaluator of a nikunjy query that the validation found
// (nil when it did not).
func (s *Service) resolveQuery(raw string, evaluator *parser.Evaluator) *ResolvedQuery {
	compiled := s.intern(raw)

	if compiled.format != NikunjyQueryFormat || compiled.trimmed == "" {
		return compiled
	}

	if evaluator != nil {
		compiled.evaluator.CompareAndSwap(nil, evaluator)

		return compiled
	}

	// a query that does not parse stays without an evaluator: the evaluation reports it, as it does for any rule
	//nolint:errcheck // pre-warms evaluator cache; error is surfaced on evaluation
	_, _ = s.evaluatorOf(compiled)

	return compiled
}

// resolve keeps the resolved query on the rule, unless it holds the one of its text already. held is the one that the
// validation of the rule returned, nil when there is none.
func (r *Rule) resolve(svc *Service, held *ResolvedQuery) {
	if r.IsDisable() || r.Query == nil {
		return
	}

	raw := *r.Query

	// a rule that holds the resolved query of its text is left alone, without any write: a flag that was published is
	// validated again while readers copy and evaluate it
	if res := r.Resolved; res != nil && res.raw == raw {
		return
	}

	if held != nil && held.raw == raw {
		r.Resolved = held
		r.Query = new(held.raw)

		return
	}

	resolved := svc.resolveQuery(raw, nil)
	r.Resolved = resolved
	r.Query = new(resolved.raw)
}

// resolveRules resolves the queries of the rules of the flag, held being the ones that the validation returned (nil
// when there is none).
func (f *InternalFlag) resolveRules(svc *Service, held []*ResolvedQuery) {
	if f.Rules == nil {
		return
	}

	for i := range *f.Rules {
		var query *ResolvedQuery
		if i < len(held) {
			query = held[i]
		}

		(*f.Rules)[i].resolve(svc, query)
	}
}

// evaluateResolved evaluates the query of the rule through what was resolved.
func (r *Rule) evaluateResolved(res *ResolvedQuery, queryCtx *queryContext) bool {
	if ev := res.evaluator.Load(); ev != nil {
		if ev.HasSegments() {
			return r.evaluateNikunjySegments(ev, res.raw, queryCtx)
		}

		return evaluateNikunjy(ev, res.raw, queryCtx)
	}

	if res.segments {
		return r.evaluateSegments(res, queryCtx)
	}

	return evaluateRule(res, queryCtx)
}
