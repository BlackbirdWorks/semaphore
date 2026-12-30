package polling

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// The bound of the wait of the pass for one object, so that one object that hangs never holds the pass (and with it
// every other flag set of the source) until the start deadline or the pass timeout.
const (
	// minReadBound is the shortest bound after the start: a source with a short interval still has time to read a file.
	minReadBound = 5 * time.Second
	// maxReadBound is the longest bound after the start: a read that takes longer is a hang, whatever the interval.
	maxReadBound = 30 * time.Second
)

const (
	// admitRead: a read of the object may start; the object is marked as read until it ends.
	admitRead admission = iota
	// admitInline: the object needs no request (its marker is held, it is known to be missing or too large): the
	// pass answers it from what it holds.
	admitInline
	// admitLate: a slow read answered since the last pass, and its answer is the state of the object.
	admitLate
	// admitRunning: a slow read of the object still runs, so no other read of it starts.
	admitRunning
)

// latePasses is how many passes after the one that began it the answer of a slow read is kept for an object that the
// passes in between did not ask for (a flag set file that was unusable in them): the answer waits for the pass that
// asks for the object, and is dropped after that, so nothing piles up for an object that left the configuration.
const latePasses = 4

// errReadBound is the cause of a read that the pass stopped waiting for at its bound.
var errReadBound = errors.New("polling: the read reached its bound")

// errReadEnded is the cause of a read that makes no further request because its lane stopped or it was cancelled.
var errReadEnded = errors.New("polling: the lane stopped")

// errNoSlot is the cause of a read that was not started because no reader of the lane came free within the bound: the
// readers are busy with reads that still run. It wraps [errReadBound].
var errNoSlot = fmt.Errorf("%w: the readers are busy", errReadBound)

// readResult is what a read hands over.
type readResult struct {
	ent *entry
	err error
}

// flight is one read that runs on a goroutine of its own. The pass takes the answer from done, or, when its wait ends
// first, marks the read abandoned (the pass goes on without the file, the read does not stop); the reader decides
// under the same lock which of the two it finds, so an answer is never lost between them.
type flight struct {
	done      chan readResult
	mu        sync.Mutex
	abandoned bool
}

// admission is what [lane.admit] decides for the read of an object.
type admission int

// lateEntry is the good answer of a slow read, with the number of the last pass that began when it arrived.
type lateEntry struct {
	ent  *entry
	pass uint64
}

// readBound is how long the pass waits for the read of one object, and for a reader to start it: the poll interval, at
// least [minReadBound] and at most [maxReadBound]. It bounds the wait of the pass, never the read: see
// [lane.boundedRead]. Zero while the first pass runs before the start deadline: nothing is served yet, so the pass
// waits as long as the requests live, and they end at the start deadline (see [lane.request]). Every object has this
// bound, a flag set file that was never served too: once the relay started, a hung file is left out of the pass at the
// bound and the other flag sets go on.
func (s *lane) readBound() time.Duration {
	if s.starting.Load() {
		return 0
	}

	return min(max(s.cfg.PollInterval, minReadBound), maxReadBound)
}

// admit decides, under the lock, what the read of one object is, and takes the snapshot the read works on.
//
// Newest wins by start order, and it holds by construction: a read of an object starts only when no read of it runs
// (the object is in reading from the start of a read to its end), so the read that runs is always the newest one that
// started, and a later read cannot have been applied. A slow read hands its answer over in the same critical section
// that frees the object ([lane.settle]), so no read of the object can start between the two.
func (s *lane) admit(w *want, key string) (want, *entry, admission) {
	s.mu.Lock()
	defer s.mu.Unlock()

	snap := *w
	snap.pass = s.started
	snap.old, snap.floor = reusable(s.cache[key], w), s.floors[key]

	late := reusable(s.late[key].ent, w)
	delete(s.late, key)

	if late != nil {
		snap.old = late

		// The answer of the slow read is the newest state that was read: it is applied whatever the listing says now.
		// The read may be old by the time of the listing (a write came after it started): the marker tells, and the
		// next pass reads again, one read time behind at most, instead of never catching up with a store whose read is
		// slower than its objects change.
		if !w.known() {
			return snap, late, admitLate
		}
	}

	if !asks(&snap) {
		return snap, nil, admitInline
	}

	if _, running := s.reading[key]; running {
		return snap, nil, admitRunning
	}

	if s.reading == nil {
		s.reading = map[string]struct{}{}
	}

	s.reading[key] = struct{}{}

	return snap, nil, admitRead
}

// reusable is the entry that was read before, when the want may be answered from it: bytes that were read while only
// flag sets with API keys named the object are not, once a flag set without keys names it. They may have been written
// for the keys, and a listing that did not change does not show that the flag set may read them: the object is read
// again. No other change drops an entry, so a flag set file that changes faster than a read never keeps an object from
// loading.
func reusable(ent *entry, w *want) *entry {
	if ent == nil || (ent.keyedOnly && !w.keyedOnly) {
		return nil
	}

	return ent
}

// asks tells that the read of the object makes a request to its store (see [lane.load]).
func asks(w *want) bool {
	switch {
	case w.known():
		return false
	case w.old != nil && w.marker != "" && w.old.listMarker == w.marker:
		return false
	case w.size > w.limit:
		return false
	}

	return true
}

// boundedRead is [lane.guardedRead] with a bound on the wait of the pass, not on the read.
//
// A read holds one of the [config.Concurrency] reader slots of the lane from its start until its goroutine ends, slow
// or not, so the requests of a lane never exceed what main made. The pass waits at most wait for a free slot (an
// object whose slot did not come free is not started: the error wraps [errReadBound], see [errNoSlot]; with busy set,
// a pass that already waited a full bound for a slot, it does not wait again), and at most wait for the answer of a
// read that makes a request. When that passes, the pass goes on without the object (the error wraps [errReadBound];
// the last good version stays), and the read goes on: it is never cancelled at the bound; it ends when the store
// answers, at the pass timeout counted from its own start (the limit the read had before), or when the lane stops. The
// answer of such a slow read is kept ([lane.settle]) and the lane is woken: the next pass applies it as an event of the
// object, with no new request. While a read runs no other read of the object starts, so a read goroutine exists for
// each object at most, and the answer of an older read can never be applied over a newer one. A wait of zero is no
// bound (the first pass before the start deadline: see [lane.readBound]).
func (s *lane) boundedRead(ctx context.Context, w *want, wait time.Duration, busy bool) (*entry, error) {
	if w.preset != nil {
		return s.guardedRead(ctx, w)
	}

	key := w.cacheKey()
	snap, late, how := s.admit(w, key)

	switch how {
	case admitLate:
		s.noteRead(key, w, false)

		if late.listMarker != "" && w.marker != "" && late.listMarker != w.marker {
			// the object changed after the slow read began: the next pass reads it again at once
			s.wake()
		}

		return late, nil
	case admitInline:
		return s.guardedRead(ctx, &snap)
	case admitRunning:
		s.noteRead(key, w, true)

		return nil, fmt.Errorf("%w: an earlier read of the object is still running", errReadBound)
	case admitRead:
	}

	if !s.takeSlot(ctx, wait, busy) {
		s.mu.Lock()
		delete(s.reading, key)
		s.mu.Unlock()

		return nil, errNoSlot
	}

	s.startedRead(key)

	res, answered := s.startRead(ctx, key, &snap, wait)
	if !answered {
		s.noteRead(key, w, true)

		return nil, fmt.Errorf("%w: after %s", errReadBound, wait)
	}

	s.noteRead(key, w, false)

	return res.ent, res.err
}

// takeSlot takes a reader slot of the lane, waiting for one at most wait (no bound when it is zero); with busy set it
// does not wait. It reports whether the slot is taken.
func (s *lane) takeSlot(ctx context.Context, wait time.Duration, busy bool) bool {
	select {
	case s.readers <- struct{}{}:
		return true
	default:
	}

	if busy {
		return false
	}

	if wait > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeoutCause(ctx, wait, errReadBound)
		defer cancel()
	}

	select {
	case s.readers <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// startRead starts the read on a goroutine and waits for it up to wait (no bound when it is zero); it reports whether
// the read answered in that time.
func (s *lane) startRead(ctx context.Context, key string, snap *want, wait time.Duration) (readResult, bool) {
	life := s.lifeDone()
	read := &flight{done: make(chan readResult, 1)}

	// The read runs under a context of its own: the values of the pass (logger, span), no cancel of the pass, the pass
	// timeout counted from the start of the read (what main allowed a read), and the end of the lane (stop, removal of
	// its place, shutdown) through the watcher. Its owner is the goroutine below: it ends when the store returns, and
	// frees the object and its reader slot then; at most one runs for each object.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.PassTimeout)

	go func() {
		select {
		case <-life:
			cancel()
		case <-rctx.Done():
		}
	}()

	go func() {
		defer cancel()

		ent, err := s.guardedRead(rctx, snap)

		read.mu.Lock()
		defer read.mu.Unlock()

		if read.abandoned {
			s.settle(key, readResult{ent: ent, err: err})

			return
		}

		// the object is free before the result is handed over: the pass that reads it next must find it so
		s.endRead(key)

		read.done <- readResult{ent: ent, err: err}
	}()

	wctx := ctx

	if wait > 0 {
		var wcancel context.CancelFunc

		wctx, wcancel = context.WithTimeoutCause(ctx, wait, errReadBound)
		defer wcancel()
	}

	select {
	case res := <-read.done:
		return res, true
	case <-wctx.Done():
	}

	if ctx.Err() != nil {
		// a stop of the pass (or its timeout): the read is cancelled and the lane waits for it, as it always did
		cancel()

		return <-read.done, true
	}

	return s.abandon(read)
}

// abandon ends the wait of the pass: a read that has finished is taken, so a finished answer is never reported as slow;
// any other goes on without the pass.
func (s *lane) abandon(read *flight) (readResult, bool) {
	read.mu.Lock()
	defer read.mu.Unlock()

	select {
	case res := <-read.done:
		return res, true
	default:
	}

	read.abandoned = true

	s.mu.Lock()
	s.slowRunning++
	s.mu.Unlock()

	return readResult{}, false
}

// settle is the end of a read that the pass did not wait for: the object and the reader slot are free, and a good
// answer is kept for the next pass, which applies it. The lane is woken to read it, and also when the last pass left
// objects not started (a reader is free for them now). A lane that stopped needs no check here: a stopped lane runs
// no pass, so what it keeps is never read, and the lane (with its answers) goes with its place; a read that ends after
// the stop with an error (the store honours the cancellation) keeps nothing.
func (s *lane) settle(key string, res readResult) {
	s.mu.Lock()
	delete(s.reading, key)
	s.slowRunning--
	wake := s.unstarted

	keep := res.err == nil && res.ent != nil && !res.ent.transient
	if keep {
		if s.late == nil {
			s.late = map[string]lateEntry{}
		}

		s.late[key] = lateEntry{ent: res.ent, pass: s.started}
	}

	s.mu.Unlock()

	<-s.readers

	if keep || wake {
		s.wake()
	}
}

// lifeDone is the end of the lane's own context, the one that a pass ends within: a stop, the removal of the place, the
// shutdown.
func (s *lane) lifeDone() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.life
}

// readEnded tells that the lane stopped or the read was cancelled: a read that goes on after it (a store that
// ignores the cancellation) makes no further request, so that nothing touches a store after its owner closed it.
func (s *lane) readEnded(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}

	select {
	case <-s.lifeDone():
		return true
	default:
		return false
	}
}

func (s *lane) setLife(done <-chan struct{}) {
	s.mu.Lock()
	s.life = done
	s.mu.Unlock()
}

// forgetLate drops the answers of slow reads that no pass asked for in [latePasses] passes.
func (s *lane) forgetLate() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, late := range s.late {
		if s.started-late.pass > latePasses {
			delete(s.late, key)
		}
	}
}

// notStarted is the entry of an object whose read was not started in this pass because no reader came free within the
// bound: the readers of the source are busy with slow reads. The last good version stays, and the next pass starts the
// read when a reader is free.
func notStarted() *entry {
	return &entry{
		problem: problemf(
			flagsource.ReasonTimeout,
			"the read was not started: the readers of the source are busy with slow reads",
		),
		transient: true,
	}
}

// timedOut is the entry of an object whose read reached its bound: a failed file like any other, with a reason of its
// own.
func (s *lane) timedOut() *entry {
	return &entry{
		problem:   problemf(flagsource.ReasonTimeout, "the read took longer than %s and still runs", s.readBound()),
		transient: true,
	}
}

// startEnded tells that the first pass of the lane runs and the start deadline has passed: a deadline error of a read
// is the one of [lane.request] then.
func (s *lane) startEnded() bool {
	//nolint:forbidigo // compares against runtime-clock StartDeadline
	return s.starting.Load() && !time.Now().Before(s.cfg.StartDeadline)
}

// startTimedOut is the entry of an object whose read the start deadline ended: the same failed file, with the same
// reason, as [lane.timedOut] gives at the passes after the start. Whoever acts on it sees one reason, whether the pass
// that told it ran before or after the start.
func startTimedOut() *entry {
	return &entry{
		problem:   problemf(flagsource.ReasonTimeout, "the read took longer than the start deadline allowed"),
		transient: true,
	}
}

// endRead frees the object and the reader slot of a read that answered within the wait of the pass.
func (s *lane) endRead(key string) {
	s.mu.Lock()
	delete(s.reading, key)
	s.mu.Unlock()

	<-s.readers
}

// noteRead records for the end of the pass that a read of the object reached its bound (slow), or that it answered.
func (s *lane) noteRead(key string, w *want, slow bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	label := flagsource.Label(w.ref.String())

	if slow {
		if s.slowSeen == nil {
			s.slowSeen = map[string]string{}
		}

		s.slowSeen[key] = label

		return
	}

	if _, logged := s.slowLogged[key]; logged {
		if s.slowBack == nil {
			s.slowBack = map[string]struct{}{}
		}

		s.slowBack[key] = struct{}{}
	}
}

// forgetSlow forgets the slow objects (reported, or noted by an abandoned pass and not yet reported) that no flag set
// names any more, or that the store does not hold, and that have no read running: they are told again when they are
// slow again, and nothing piles up for them. named are the objects of the pass. Only a pass that read everything knows
// them: one with trouble, one that the request limit cut and one with a flag set file whose names are not all known,
// whatever the reason (it has a problem, or does not parse), forget nothing.
func (s *lane) forgetSlow(trouble []string, cut bool, units []*unit, named ...[]want) {
	if len(trouble) > 0 || cut || slices.ContainsFunc(units, func(unt *unit) bool {
		return unt.problem != nil || unt.file == nil
	}) {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.slowLogged) == 0 && len(s.slowSeen) == 0 {
		return
	}

	held := map[string]struct{}{}

	for _, wants := range named {
		for i := range wants {
			if !wants[i].absent {
				held[wants[i].cacheKey()] = struct{}{}
			}
		}
	}

	gone := func(key, _ string) bool {
		_, isHeld := held[key]
		_, running := s.reading[key]

		return !isHeld && !running
	}

	maps.DeleteFunc(s.slowLogged, gone)
	// else the report of this pass would take back what is forgotten here, and warn again
	maps.DeleteFunc(s.slowSeen, gone)
}

// reportSlow logs, once a pass has read everything, the objects that started to reach their bound (a warning) and the
// ones that answer again (information): nothing while their state stays the same.
func (s *lane) reportSlow(ctx context.Context) {
	s.mu.Lock()

	var started, ended []string

	for key, label := range s.slowSeen {
		if _, logged := s.slowLogged[key]; !logged {
			if s.slowLogged == nil {
				s.slowLogged = map[string]string{}
			}

			s.slowLogged[key] = label
			started = append(started, label)
		}
	}

	for key := range s.slowBack {
		if _, still := s.slowSeen[key]; still {
			continue
		}

		if label, logged := s.slowLogged[key]; logged {
			delete(s.slowLogged, key)

			ended = append(ended, label)
		}
	}

	s.slowSeen, s.slowBack = nil, nil
	s.mu.Unlock()

	slices.Sort(started)
	slices.Sort(ended)

	for _, label := range started {
		s.log.LogAttrs(ctx, slog.LevelWarn,
			"flag source: the read of an object reached its time bound, the last good version stays",
			slog.String("object", label), slog.String("bound", s.readBound().String()))
	}

	for _, label := range ended {
		s.log.LogAttrs(ctx, slog.LevelInfo, "flag source: an object whose read reached its time bound is read again",
			slog.String("object", label))
	}
}
