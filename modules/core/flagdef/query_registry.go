package flagdef

import (
	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/queryregistry"
)

// retainQueries compiles the queries of the enabled rules and keeps them in the Service until rules is garbage
// collected, so that the first evaluation after a load compiles nothing, and so that a reload that replaces a query
// releases it. A query that several rules share is compiled once. A query that is not kept here (the rule was never
// validated) is compiled and memoized by the Service when it is first evaluated.
func (s *Service) retainQueries(rules *[]Rule) {
	queryregistry.Retain(&s.queries, rules, queryOf, func(raw string) (*ResolvedQuery, bool) {
		if kept, ok := s.queries.Load(raw); ok {
			return kept, true
		}

		s.compilations.Add(1)

		return newCompiledQuery(raw), true
	})
}

// queryOf is the query of an enabled rule that has one, false for the other rules.
func queryOf(rule *Rule) (string, bool) {
	if rule.IsDisable() || rule.Query == nil {
		return "", false
	}

	return *rule.Query, true
}
