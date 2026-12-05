package flagdef

import (
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// ResolvedQuery is the compiled form and the evaluator of the query of a rule, kept on the rule when the flag is
// validated (or when a scheduled flag is built), so that evaluating the rule looks nothing up by the text of its query.
// The Service keeps one compiled query and one evaluator for each text: the rules that share a text share them.
//
// It is derived data, like Rule.QueryHash: it is never read from or written to a configuration, and it is exported
// only because the notifier compares flags with cmp.Equal, which rejects unexported fields. It is immutable after the
// rule is validated and safe for concurrent use: the evaluator compiles its rule once and keeps no state per
// evaluation.
type ResolvedQuery struct {
	// evaluator is the parsed nikunjy query, nil for a JsonLogic query and for an empty one.
	evaluator *parser.Evaluator
	// compiled is the compiled form of the query text.
	compiled *compiledQuery
	// query is the text that was resolved: a rule whose query was replaced afterwards does not use it.
	query string
}

// Equal makes the notifier ignore the resolved query: it is derived from Rule.Query, which is compared.
func (*ResolvedQuery) Equal(*ResolvedQuery) bool { return true }

// resolveQuery returns what evaluating the query of the rule needs, nil when the rule has no query to evaluate. A
// nikunjy evaluator that is not known is read from the Service, which parses a text once.
func (s *Service) resolveQuery(raw string, evaluator *parser.Evaluator) *ResolvedQuery {
	var compiled *compiledQuery
	if kept, ok := s.queries.Load(raw); ok {
		compiled = kept
	} else {
		compiled = s.compiledQuery(raw)
	}

	if compiled.format == NikunjyQueryFormat && compiled.trimmed != "" && evaluator == nil {
		// a query that does not parse stays unresolved: the evaluation reports it, as it does for any other rule
		if parsed, err := s.nikunjy.Get(compiled.trimmed); err == nil {
			evaluator = parsed
		}
	}

	if compiled.format != NikunjyQueryFormat || compiled.trimmed == "" {
		evaluator = nil
	}

	return &ResolvedQuery{evaluator: evaluator, compiled: compiled, query: raw}
}

// resolve keeps the resolved query on the rule, unless it holds the one of its text already.
func (r *Rule) resolve(svc *Service, evaluator *parser.Evaluator) {
	if r.IsDisable() || r.Query == nil {
		return
	}

	raw := *r.Query
	if res := r.Resolved; res != nil && res.query == raw && (evaluator == nil || res.evaluator == evaluator) {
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
	if ev := res.evaluator; ev != nil {
		if ev.HasSegments() {
			return r.evaluateNikunjySegments(ev, res.compiled.trimmed, queryCtx)
		}

		return evaluateNikunjy(ev, res.compiled.trimmed, queryCtx)
	}

	if res.compiled.segments {
		return r.evaluateSegments(res.compiled, queryCtx)
	}

	return evaluateRule(res.compiled, queryCtx)
}
