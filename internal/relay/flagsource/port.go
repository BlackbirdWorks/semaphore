package flagsource

import (
	"context"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Source is the port of a change source. Its whole capability set is here: a caller never looks for more with a type
// assertion.
type Source interface {
	// Run delivers events on out, in order for each object, until ctx is done. It blocks while out is full and never
	// drops an event. It returns nil when ctx ended, and an error only for a failure it cannot go on from. It does not
	// close out.
	Run(ctx context.Context, out chan<- Event) error
	// Refresh looks for changes now, and returns when the pass that it caused has ended: nil when it succeeded, the
	// failure of the pass otherwise. Calls that arrive together may share a pass, and a pass that was already running
	// when the call arrived does not count. A source that is told about changes has nothing to run: it returns nil
	// when it has delivered what it knows.
	Refresh(ctx context.Context) error
	// Nudge asks the source to look for changes now instead of at its next time. It never blocks. It reports whether
	// the request was taken: false when the source is waiting after failed passes (a notification never makes it
	// ask a store that is failing). A source that is told about changes may treat it as a hint.
	Nudge() bool
	// Stats is what the source did, without blocking it.
	Stats() Stats
}

// Stats is the work of a source. It holds no API key and no content.
type Stats struct {
	// LastPass is the end of the last finished pass; zero when there was none.
	LastPass time.Time `json:"lastPass,omitzero"`
	// LastPassAt is the elapsed-time mark of LastPass, for its age; it is never published.
	LastPassAt clock.Mark `json:"-"`
	// LastErrorAt is the time of LastError; zero when LastError is empty.
	LastErrorAt time.Time `json:"lastErrorAt,omitzero"`
	// LastError is why the last pass of a place failed; empty when the last pass of every place succeeded. A place
	// that succeeds clears only its own failure, so the error of another place that still fails stays (the most recent
	// one when several fail). It names objects, never values.
	LastError string `json:"lastError,omitempty"`
	// Sources are the places the source looks at, each with a loop of its own; empty while the source does not run.
	Sources []SourceStats `json:"sources,omitempty"`
	// Passes counts the passes that finished, Failures the ones that did not.
	Passes   uint64 `json:"passes"`
	Failures uint64 `json:"failures"`
	// Reports counts the ends of a pass that the source sent to its consumer, the ones of passes that failed too (a
	// failed pass tells its place as incomplete). A caller that asked for a pass waits for the consumer to handle this
	// many. It is not published.
	Reports uint64 `json:"-"`
	// Disagreements counts the objects whose read, in one pass, did not give the marker of the listing that asked for it
	// (a write came between the two, the store answers from a replica that is behind, or a "not modified" answer
	// contradicted the listing): once for each object and pass, however many requests that pass made. Each costs a
	// further read at the next pass; a count that keeps rising with no writes says that the store never agrees with
	// its listing.
	Disagreements uint64 `json:"disagreements"`
	// Rereads counts the reads of one object that a store repeated because its value changed while it was read: the
	// early signal of a writer that changes a flag set faster than the relay reads it.
	Rereads uint64 `json:"rereads"`
	// RereadsExhausted counts the object reads that ended as the store gave up on a value that kept changing: the
	// previous flags stay. Once for each object and pass.
	RereadsExhausted uint64 `json:"rereadsExhausted"`
	// Running is the number of passes in progress now: at most one for each place, zero when the source is stopped.
	Running int `json:"running"`
	// SlowReads is the number of reads that the passes stopped waiting for (they reached their time bound) and that
	// still run: each one belongs to an object that is reported as `timeout`. It falls when the store answers.
	SlowReads int `json:"slowReads,omitempty"`
	// SlowObjects is the number of objects whose read reached its time bound and that have not been read since. An
	// object is forgotten when no read of it runs and either no flag set names it any more or the store no longer
	// holds it. Nothing is forgotten in a pass that had trouble, was cut by the request limit, or could not read a
	// flag set file of the source.
	SlowObjects int `json:"slowObjects,omitempty"`
}

// SourceStats is the work of one place that a source looks at.
type SourceStats struct {
	// RunningSince is when the pass in progress started; zero when none runs. A place whose pass runs for much longer
	// than its interval does not answer.
	RunningSince time.Time `json:"runningSince,omitzero"`
	// Source names the place.
	Source string `json:"source"`
	// Attempts counts the passes that started: one pass at a time, so a place that does not answer adds none.
	Attempts uint64 `json:"attempts"`
	// Running tells that a pass of the place is in progress.
	Running bool `json:"running"`
}
