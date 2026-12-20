package storekit

import (
	"sync"
)

// LeftOut remembers, for each table a store reads, what the last read left out of the flag set file (the rows or items
// that are no flag, and the names that more than one row used), so that a store logs a condition once when it appears
// or changes, not at every poll. Its zero value is ready to use and it is safe for concurrent use.
type LeftOut struct {
	last map[string][2]int
	mu   sync.Mutex
}

// LeftOutChange is what a read says of the rows left out, compared with the read before.
type LeftOutChange int

// The changes of what a read leaves out.
const (
	// LeftOutSame: the counts are the ones of the last read.
	LeftOutSame LeftOutChange = iota
	// LeftOutChanged: something is left out, and it is new or its counts changed.
	LeftOutChanged
	// LeftOutCleared: nothing is left out any more, and the read before left something out.
	LeftOutCleared
)

// Observe compares the counts of the table with the ones of the last read, and remembers them. The first read of a
// table with something left out is a change, and so is the first one after a read that left nothing out. Two reads with
// the same counts are the same state even if the rows differ: the counts are what the store knows without keeping the
// names of the rows.
func (l *LeftOut) Observe(table string, notFlag, replaced int) LeftOutChange {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := [2]int{notFlag, replaced}
	if l.last[table] == now {
		return LeftOutSame
	}

	if now == [2]int{} {
		delete(l.last, table)

		return LeftOutCleared
	}

	if l.last == nil {
		l.last = map[string][2]int{}
	}

	l.last[table] = now

	return LeftOutChanged
}
