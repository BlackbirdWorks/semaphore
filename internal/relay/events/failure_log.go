package events

import (
	"sync"
	"time"
)

const (
	// failureTextLimit is the number of bytes of an error message that the failure log compares: a longer message
	// is cut to it.
	failureTextLimit = 64
	// failureChangeEvery is the shortest time between two lines of one failure: a message that changes with every
	// flush (a port, a request id, a time) logs one line a minute at most.
	failureChangeEvery = time.Minute
	// failureRemindEvery is the time after which a failure that goes on logs a reminder.
	failureRemindEvery = 15 * time.Minute
)

const (
	// failureQuiet logs nothing: the failure is the one the last line told.
	failureQuiet failureKind = iota
	// failureNew logs the failure: the first of a run, or one of another class.
	failureNew
	// failureChanged logs a failure of the same class whose message differs from the one of the last line.
	failureChanged
	// failureReminder logs a failure that goes on, the same message as the last line.
	failureReminder
)

// failureKind says what the failure log of an exporter does with a failed batch.
type failureKind int

// failureLog throttles the lines of a failure that goes on: one line for a new class, one when the message changes
// (at most one a minute), a reminder every fifteen minutes, and nothing else. A flush that passes ends the run.
type failureLog struct {
	lineAt    time.Time
	runAt     time.Time
	class     ErrorClass
	text      string
	runFailed int
	failed    int
	mu        sync.Mutex
	active    bool
}

// failureVerdict is the answer of [failureLog.note].
type failureVerdict struct {
	kind   failureKind
	failed int
}

// failureEnd is the run of failures that a passing flush ended.
type failureEnd struct {
	since  time.Time
	failed int
	told   bool
}

// note records one failed batch of the given class and message, at the given time, and says whether a line is due.
func (f *failureLog) note(class ErrorClass, message string, now time.Time) failureVerdict {
	text := message[:min(len(message), failureTextLimit)]

	f.mu.Lock()
	defer f.mu.Unlock()

	f.failed++
	f.runFailed++

	if !f.active {
		f.runAt = now
	}

	kind := failureQuiet

	switch {
	case !f.active || f.class != class:
		kind = failureNew
	case f.text != text && now.Sub(f.lineAt) >= failureChangeEvery:
		kind = failureChanged
	case f.text == text && now.Sub(f.lineAt) >= failureRemindEvery:
		kind = failureReminder
	}

	if kind == failureQuiet {
		return failureVerdict{kind: kind, failed: f.failed}
	}

	verdict := failureVerdict{kind: kind, failed: f.failed}
	f.active, f.class, f.text, f.lineAt, f.failed = true, class, text, now, 0

	return verdict
}

// end ends the run of a failure and says whether a line had told it, how many flushes failed and since when.
func (f *failureLog) end() failureEnd {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := failureEnd{told: f.active, failed: f.runFailed, since: f.runAt}
	f.active, f.failed, f.runFailed = false, 0, 0

	return out
}
