package flagdef

// Stats is a view of what a [Service] holds and of the work it did to build it. An application that embeds the engine
// can export the numbers as metrics, to see a cache that grows without end or a query that is compiled again and
// again.
//
// Each number is exact when it is read, and they are read one after the other: a view taken while flags are evaluated
// or loaded may not be consistent between two fields. Reading it counts the entries that are held, so it takes time in
// proportion to their number: read it when you export metrics, not for each evaluation. It does not slow the
// evaluations down.
type Stats struct {
	// QueriesCompiled is the number of times a query text was compiled, since the Service was created, by the
	// validation of a flag or by an evaluation of a rule that was not validated. A query text is compiled once while a
	// loaded flag keeps it, whatever the number of rules, flags and evaluations that use it (a few more only when
	// evaluations on several goroutines meet a text that is new at the same instant).
	QueriesCompiled uint64
	// QueriesParsed is the number of times a nikunjy query text was parsed, since the Service was created. A text is
	// parsed once while a loaded flag keeps it.
	QueriesParsed uint64
	// CompiledQueries is the number of query texts whose compiled form the Service keeps for rules that were not
	// validated (a flag that is evaluated without being loaded). They stay until [Service.Close]: a Service that
	// evaluates flags of that kind with queries that keep changing grows. The engine validates the flags it loads, so
	// for it this is zero.
	CompiledQueries int
	// ValidatedQueries is the number of query texts whose compiled form the Service keeps for the flags that were
	// validated. A reload that drops a flag releases the texts that only it used, once the garbage collector has
	// collected the flag.
	ValidatedQueries int
	// ParsedQueries is the number of parsed nikunjy queries that the Service keeps. The texts of flags that a reload
	// dropped are released.
	ParsedQueries int
	// ScheduledFlags is the number of flags with a scheduled rollout whose flag at a step the Service keeps. The flags
	// that a reload dropped are released.
	ScheduledFlags int
}

// Stats returns the view of the Service, see [Stats]. It is safe for concurrent use, and a nil Service has an empty
// view.
func (s *Service) Stats() Stats {
	if s == nil {
		return Stats{}
	}

	return Stats{
		QueriesCompiled:  s.compilations.Load(),
		QueriesParsed:    s.parsed.Load(),
		CompiledQueries:  s.compiledLen(),
		ValidatedQueries: s.queries.Len(),
		ParsedQueries:    s.parsedLen(),
		ScheduledFlags:   s.scheduled.Len(),
	}
}

// compiledLen is the number of entries of the compiled queries of the rules that were not validated. It counts them,
// so it is exact whatever runs beside it.
func (s *Service) compiledLen() int {
	count := 0

	s.compiled.Range(func(any, any) bool {
		count++

		return true
	})

	return count
}

// KeepsQueryOf reports whether the compiled form of the query of rule is the one that the Service keeps for the flags
// it validated: true for a rule that this Service resolved, false for a rule with no query, no compiled form, or a
// compiled form made by another Service (a flag that was validated by one Service and served by another).
//
// It is for a host that hands flags from the Service that validated them to another that serves them, and wants to know
// that the served rules answer through the compiled queries of the serving Service (and so release them with it).
// The counts of [Stats] cannot tell whose compiled query a rule holds; this compares the pointer. It only reads the
// registry of the Service, so it is safe for concurrent use, with evaluations and loads. The Service keeps a query for
// as long as the flag that holds its rules is reachable: keep the flag until the call returns.
func (s *Service) KeepsQueryOf(rule *Rule) bool {
	if s == nil || rule == nil || rule.Query == nil || rule.Resolved == nil {
		return false
	}

	kept, ok := s.queries.Load(*rule.Query)

	return ok && kept == rule.Resolved
}

// parsedLen is the number of resolved queries that hold a parsed nikunjy evaluator: the ones of the validated rules and
// the memoized ones of the rules that were not validated.
func (s *Service) parsedLen() int {
	count := s.queries.Count(func(q *ResolvedQuery) bool { return q.evaluator.Load() != nil })

	s.compiled.Range(func(_, v any) bool {
		if q, ok := v.(*ResolvedQuery); ok && q.evaluator.Load() != nil {
			count++
		}

		return true
	})

	return count
}
