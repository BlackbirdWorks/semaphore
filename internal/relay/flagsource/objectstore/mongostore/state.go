package mongostore

import (
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// fileState is what the store keeps of one file beyond its set. It belongs to the set that built it: a pass touches
// only the state it was bound to, so a pass that finishes after [Store.Retain] dropped the file writes into a state
// that nothing refers to.
type fileState struct {
	// owner is the set the state belongs to.
	owner *deltaset.Set
	// unreadable are the flag names of the file whose document cannot be read now, with their update time.
	unreadable map[string]int64
	// cache is the last flag file built from the owner.
	cache assembled
	// asked is the elapsed time at which the opt-in was last asked of the server.
	asked time.Duration
	// suspectSince is the elapsed time of the last full read that showed stale update times.
	suspectSince time.Duration
	// clock is the clock of the server at the last committed read, in UTC milliseconds.
	clock    int64
	mode     readMode
	reason   reason
	hasClock bool
	// suspected is true while the update times are not kept current (see settleStale).
	suspected bool
}

// bind returns the state of the file for the set, a new one when the file has none or belongs to another set.
func (s *Store) bind(file string, set *deltaset.Set) *fileState {
	s.mu.Lock()
	defer s.mu.Unlock()

	state := s.files[file]
	if state == nil || state.owner != set {
		state = &fileState{owner: set, unreadable: map[string]int64{}}
		s.files[file] = state
	}

	return state
}
