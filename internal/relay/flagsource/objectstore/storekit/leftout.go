package storekit

import "sync"

// LeftOut remembers, for each table a store reads, what the last read left out of the flag set file (the rows or items
// that are no flag, and the names that more than one row used), so that a store logs a condition once when it appears
// or changes, not at every poll. Its zero value is ready to use and it is safe for concurrent use.
type LeftOut struct {
	last map[string][2]int
	mu   sync.Mutex
}

// Changed reports whether the counts of the table differ from the ones of the last read, and remembers them. The first
// read of a table with something left out is a change, and so is the first one after a read that left nothing out.
func (l *LeftOut) Changed(table string, notFlag, replaced int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := [2]int{notFlag, replaced}
	if l.last[table] == now {
		return false
	}

	if now == [2]int{} {
		delete(l.last, table)

		return false
	}

	if l.last == nil {
		l.last = map[string][2]int{}
	}

	l.last[table] = now

	return true
}
