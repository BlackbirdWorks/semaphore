package mongostore

import (
	"sync/atomic"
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
	// shown is what Stats says of the file; it is set at the end of each change, under the pass of the file, and read
	// by Stats at any time.
	shown atomic.Pointer[shownState]
	// cache is the last flag file built from the owner.
	cache assembled
	// asked is the elapsed time at which the opt-in was last asked of the server.
	asked time.Duration
	// suspectSince is the elapsed time of the last full read that showed stale update times.
	suspectSince time.Duration
	// clock is the clock of the server at the last committed read, in UTC milliseconds.
	clock  int64
	mode   readMode
	reason reason
	// hasClock is true once a read gave the clock of the server.
	hasClock bool
	// suspected is true while the update times are not kept current (see settleStale).
	suspected bool
	// tried is true once the statement was put to the server for this file (the state is new after Retain).
	tried bool
	// refused is true while the server refuses the statement for a reason other than the missing index.
	refused bool
	// failures counts the consecutive statements that failed without any answer about the index (reset by an answer).
	failures int8
	// failing is true while the statement keeps failing for a file known to be opted in (it was logged once).
	failing bool
	// hadIndex is true once the collection was seen opted in: the file stays listed when the index is gone.
	hadIndex bool
}

// shownState is what Stats says of a file: whether it is listed, and why it is read in full.
type shownState struct {
	cause  deltaset.Cause
	listed bool
}

// publish makes the state of the file the one Stats shows. A collection that never opted in is not listed; one that
// did and lost its index is, with the cause.
func (f *fileState) publish() {
	shown := &shownState{listed: f.mode == modeReady || f.hadIndex || f.refused}

	switch {
	case f.refused:
		shown.cause = deltaset.CauseStatementRefused
	case f.failing:
		shown.cause = deltaset.CauseStatementFailing
	case f.mode != modeReady && f.hadIndex:
		shown.cause = deltaset.CauseIndexDropped
	case f.reason == reasonBare:
		shown.cause = deltaset.CauseDocumentsWithoutUpdateTime
	case f.reason == reasonDuplicate:
		shown.cause = deltaset.CauseDuplicateNames
	case f.suspected:
		shown.cause = deltaset.CauseStaleUpdateTimes
	}

	f.shown.Store(shown)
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
