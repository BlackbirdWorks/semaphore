package metric

import (
	"iter"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

// flagEntry is the pair of series (the evaluations and the bulk counts) of one flag name, shared by every flag set
// that holds a flag of that name. The counters are made on the first count, never before: a flag that is never
// evaluated has no series, as it never had.
type flagEntry struct {
	eval atomic.Pointer[prometheus.Counter]
	bulk atomic.Pointer[prometheus.Counter]
	name string
	// refs is the number of retained sets that hold the entry, dead is set when it is zero: both belong to
	// Metrics.seriesMu.
	refs int
	dead bool
}

// FlagSeries holds the series of the flags of one flag set generation, resolved when the generation is built: a count
// is an atomic load and an increment, with no label map and no hash of the flag name by the vector. It is made by
// [Metrics.RetainFlagSeries], and [FlagSeries.Release] gives its flags back when the generation is replaced, so that
// the series of a flag that no generation holds any more are deleted from the registry and do not pile up over the
// reloads of a relay whose flags change names.
//
// The set is immutable: it is read by many requests at once. A request that still holds a released set (it began
// before the swap) counts on the series of the flags that other generations hold, and on nothing for a flag that was
// removed: it never makes a series again. A nil *FlagSeries counts nothing.
type FlagSeries struct {
	metrics *Metrics
	entries map[string]*flagEntry
	// released makes Release safe to call more than once.
	released atomic.Bool
}

// seriesTable is what Metrics keeps of the retained flags.
type seriesTable struct {
	entries map[string]*flagEntry
	mu      sync.Mutex
}

// RetainFlagSeries returns the series of the named flags (size is how many there are: the map of the set is made with
// that room, so it does not grow while it is filled) for one flag set generation, or nil when the metrics are not
// set up (a nil set counts nothing, the caller falls back on [Metrics.IncFlagEvaluation]). The caller calls Release on
// the result when the generation is replaced.
func (m *Metrics) RetainFlagSeries(size int, names iter.Seq[string]) *FlagSeries {
	if m == nil || m.flagEvaluationCounter.MetricVec == nil {
		return nil
	}

	table := &m.series

	table.mu.Lock()
	defer table.mu.Unlock()

	if table.entries == nil {
		table.entries = make(map[string]*flagEntry)
	}

	held := make(map[string]*flagEntry, max(size, 0))

	for name := range names {
		if _, again := held[name]; again {
			continue
		}

		entry, ok := table.entries[name]
		if !ok {
			entry = &flagEntry{name: name}
			table.entries[name] = entry
		}

		entry.refs++
		held[name] = entry
	}

	return &FlagSeries{metrics: m, entries: held}
}

// Holds reports whether the set holds exactly the named flags (size of them): a generation with the same flags
// takes the set over and retains nothing. The names must be distinct (the keys of a map are): the check is that the
// count matches and that every name is held.
func (s *FlagSeries) Holds(size int, names iter.Seq[string]) bool {
	if s == nil || len(s.entries) != size || s.released.Load() {
		return false
	}

	for name := range names {
		if _, ok := s.entries[name]; !ok {
			return false
		}
	}

	return true
}

// Release gives the flags of the set back. A series that no set holds any more is deleted from the registry. A second
// call does nothing.
func (s *FlagSeries) Release() {
	if s == nil || s.released.Swap(true) {
		return
	}

	metrics := s.metrics
	table := &metrics.series

	table.mu.Lock()
	defer table.mu.Unlock()

	for name, entry := range s.entries {
		entry.refs--
		if entry.refs > 0 {
			continue
		}

		entry.dead = true

		delete(table.entries, name)
		metrics.flagEvaluationCounter.DeleteLabelValues(name)
		metrics.allFlagCounterWithFlag.DeleteLabelValues(name)

		if name == FlagNotFoundLabelValue {
			metrics.flagNotFoundCounter.Store(nil)
		}
	}
}

// CountEvaluation counts an evaluation of the flag, as [Metrics.IncFlagEvaluation] does. It reports false when the set
// does not hold the flag: the caller counts it by name.
func (s *FlagSeries) CountEvaluation(flagName string) bool {
	if s == nil {
		return false
	}

	entry, ok := s.entries[flagName]
	if !ok {
		return false
	}

	if counter := entry.eval.Load(); counter != nil {
		(*counter).Inc()

		return true
	}

	s.metrics.resolve(entry, &entry.eval, &s.metrics.flagEvaluationCounter)

	return true
}

// CountBulk counts the flag in a bulk evaluation, as [Metrics.IncBulkFlag] does. The caller asks
// [Metrics.ShouldCollectBulkMetrics] first. It reports false when the set does not hold the flag.
func (s *FlagSeries) CountBulk(flagName string) bool {
	if s == nil {
		return false
	}

	entry, ok := s.entries[flagName]
	if !ok {
		return false
	}

	if counter := entry.bulk.Load(); counter != nil {
		(*counter).Inc()

		return true
	}

	s.metrics.resolve(entry, &entry.bulk, &s.metrics.allFlagCounterWithFlag)

	return true
}

// resolve makes the series of an entry on its first count and counts on it. An entry that was released counts
// nothing and makes no series.
func (m *Metrics) resolve(entry *flagEntry, slot *atomic.Pointer[prometheus.Counter], vec *prometheus.CounterVec) {
	table := &m.series

	table.mu.Lock()
	defer table.mu.Unlock()

	if entry.dead {
		return
	}

	counter := slot.Load()
	if counter == nil {
		made := vec.WithLabelValues(entry.name)
		counter = &made
		slot.Store(counter)
	}

	(*counter).Inc()
}
