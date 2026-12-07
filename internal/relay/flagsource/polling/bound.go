package polling

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// The bound of the read of one object, so that one object that hangs never holds the pass (and with it every other flag
// set of the source) until the start deadline or the pass timeout.
const (
	// startBoundDivisor makes the bound of a read before the start deadline a share of the time left to it: a quarter,
	// so that the flag sets whose files answered are served well before the deadline.
	startBoundDivisor = 4
	// minReadBound is the shortest bound after the start: a source with a short interval still has time to read a file.
	minReadBound = 5 * time.Second
	// maxReadBound is the longest bound after the start: a read that takes longer is a hang, whatever the interval.
	maxReadBound = 30 * time.Second
)

// errReadBound is the cause of a read that the pass stopped waiting for at its bound.
var errReadBound = errors.New("polling: the read reached its bound")

// errReadEnded is the cause of a read that makes no further request because its lane stopped or it was cancelled.
var errReadEnded = errors.New("polling: the lane stopped")

// errConnSlow is the cause of a read that the pass did not start, or cut at its bound, because the connection already
// has [lane.slowCap] reads running past their bound. It wraps [errReadBound].
var errConnSlow = fmt.Errorf("%w: the reads of the connection are slow", errReadBound)

// readOutcome is how the wait of the pass for one read ended.
type readOutcome int

const (
	// readAnswered: the read answered within its bound.
	readAnswered readOutcome = iota
	// readSlow: the bound passed; the read runs on (it counts in the slow set of its connection).
	readSlow
	// readCut: the bound passed and the slow set of the connection was full: the read is cancelled.
	readCut
)

// slowCap is the most reads of one connection that may run past their bound: [config.Concurrency], and at least
// [downAfter], so that the reads of a pass that the first few slow files do not hold are still started. With the
// reads that the pass waits for (at most [config.Concurrency]) one connection of a lane has at most
// [config.Concurrency] plus this many requests running, whatever the store does; main had [config.Concurrency].
//
// A read that is cut at its bound is cancelled, but it counts against the connection until its goroutine really ends,
// and its object stays "reading" (no second read of it starts). A store that ignores the cancellation therefore holds
// its slots until the pass timeout ends the context of the read: no read of that connection starts while the limit is
// reached, its objects are reported `timeout` meanwhile, and the last good flags stay.
func (s *lane) slowCap() int { return max(s.cfg.Concurrency, downAfter) }

// readBound is how long the pass waits for the read of one object: before the start deadline a quarter of the time
// left to it when the pass began, after it the poll interval, at least [minReadBound] and at most [maxReadBound]. It
// bounds the wait of the pass, never the read: see [lane.boundedRead].
func (s *lane) readBound() time.Duration {
	if bound := time.Duration(s.startBound.Load()); bound > 0 {
		return bound
	}

	return min(max(s.cfg.PollInterval, minReadBound), maxReadBound)
}

// beginStartBound fixes the wait of the reads of the first pass, before the start deadline; zero when it does not
// apply.
func (s *lane) beginStartBound(starting bool) {
	if !starting {
		s.startBound.Store(0)

		return
	}

	s.startBound.Store(int64(time.Until(s.cfg.StartDeadline) / startBoundDivisor))
}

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
	// cut tells that the read was cancelled at its bound: it is not in the slow set.
	cut bool
}

// admission is what [lane.admit] decides for the read of an object.
type admission int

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
	// admitBlocked: the pass already cut a read of the connection of the object, or the connection already has
	// [config.Concurrency] plus [lane.slowCap] reads running (a cut read that ignores the cancellation runs on and counts
	// until its goroutine ends): no read of it starts.
	admitBlocked
)

// admit decides, under the lock, what the read of one object is, and takes the snapshot the read works on.
//
// Newest wins by start order, and it holds by construction: a read of an object starts only when no read of it runs
// (the object is in reading from the start of a read to its end), so the read that runs is always the newest one that
// started, and a later read cannot have been applied. A slow read hands its answer over in the same critical section
// that frees the object ([lane.settle]), so no read of the object can start between the two.
func (s *lane) admit(w *want, key string, blocked bool) (want, *entry, admission) {
	s.mu.Lock()
	defer s.mu.Unlock()

	snap := *w
	snap.old, snap.floor = s.cache[key], s.floors[key]

	late := s.late[key].ent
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

	if blocked || s.connReads[w.ref.Connection] >= s.cfg.Concurrency+s.slowCap() {
		return snap, nil, admitBlocked
	}

	if s.reading == nil {
		s.reading = map[string]struct{}{}
	}

	s.reading[key] = struct{}{}

	if s.connReads == nil {
		s.connReads = map[string]int{}
	}

	s.connReads[w.ref.Connection]++

	return snap, nil, admitRead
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
// The pass waits at most wait for the answer of a read that makes a request. When that passes, the pass goes on without
// the object (the error wraps [errReadBound]; the last good version stays), and the read goes on: it ends when the
// store answers, at the pass timeout counted from its own start (the bound the read had before), or when the lane
// stops. The answer of such a slow read is kept ([lane.settle]) and the lane is woken: the next pass applies it as an
// event of the object, with no new request. While a slow read runs no other read of the object starts, so a read
// goroutine exists for each object at most, and the answer of an older read can never be applied over a newer one.
func (s *lane) boundedRead(ctx context.Context, w *want, wait time.Duration, blocked bool) (*entry, error) {
	if w.preset != nil {
		return s.guardedRead(ctx, w)
	}

	key := w.cacheKey()
	snap, late, how := s.admit(w, key, blocked)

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
	case admitBlocked:
		s.noteRead(key, w, true)

		return nil, fmt.Errorf("%w: not started", errConnSlow)
	case admitRead:
	}

	res, outcome := s.startRead(ctx, key, &snap, wait)
	switch outcome {
	case readSlow:
		s.noteRead(key, w, true)

		return nil, fmt.Errorf("%w: after %s", errReadBound, wait)
	case readCut:
		s.noteRead(key, w, true)

		return nil, fmt.Errorf("%w: cut after %s", errConnSlow, wait)
	case readAnswered:
	}

	s.noteRead(key, w, false)

	return res.ent, res.err
}

// startRead starts the read on a goroutine and waits for it up to wait; it reports how the wait ended.
func (s *lane) startRead(ctx context.Context, key string, snap *want, wait time.Duration) (readResult, readOutcome) {
	life := s.lifeDone()
	read := &flight{done: make(chan readResult, 1)}

	// The read runs under a context of its own: the values of the pass (logger, span), no cancel of the pass, the pass
	// timeout counted from the start of the read (what main allowed a read), and the end of the lane (stop, removal of
	// its place, shutdown) through the watcher. Its owner is the goroutine below: it ends when the store returns, and
	// frees the object then; at most one runs for each object.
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
			if read.cut {
				// a read that was cut still counts against its connection until it really ends (a store that ignores
				// the cancellation runs on): its answer is dropped
				ent, err = nil, errReadEnded
			}

			s.settle(key, snap.ref.Connection, readResult{ent: ent, err: err})

			return
		}

		// the object is free before the result is handed over: the pass that reads it next must find it so
		s.endRead(key, snap.ref.Connection)

		read.done <- readResult{ent: ent, err: err}
	}()

	wctx, wcancel := context.WithTimeoutCause(ctx, wait, errReadBound)
	defer wcancel()

	select {
	case res := <-read.done:
		return res, readAnswered
	case <-wctx.Done():
	}

	if ctx.Err() != nil {
		// a stop of the pass (or its timeout): the read is cancelled and the lane waits for it, as it always did
		cancel()

		return <-read.done, readAnswered
	}

	res, outcome := s.abandon(read, snap.ref.Connection)
	if outcome == readCut {
		cancel()
	}

	return res, outcome
}

// abandon ends the wait of the pass: a read that has finished is taken, so a finished answer is never reported as slow;
// any other goes on without the pass.
func (s *lane) abandon(read *flight, connection string) (readResult, readOutcome) {
	read.mu.Lock()
	defer read.mu.Unlock()

	select {
	case res := <-read.done:
		return res, readAnswered
	default:
	}

	read.abandoned = true

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.slowConn == nil {
		s.slowConn = map[string]int{}
	}

	// a cut read is counted as well, until its goroutine ends
	full := s.slowConn[connection] >= s.slowCap()

	s.slowConn[connection]++
	s.slowRunning++

	if full {
		read.cut = true

		return readResult{}, readCut
	}

	return readResult{}, readSlow
}

// settle is the end of a read that the pass did not wait for: the object is free, and a good answer is kept for the
// next pass, which applies it. The lane is woken to read it. A lane that stopped needs no check here: a stopped lane
// runs no pass, so what it keeps is never read, and the lane (with its answers) goes with its place; a read that ends
// after the stop with an error (the store honours the cancellation) keeps nothing.
func (s *lane) settle(key, connection string, res readResult) {
	s.mu.Lock()
	delete(s.reading, key)
	s.connReads[connection]--
	s.slowRunning--
	s.slowConn[connection]--

	keep := res.err == nil && res.ent != nil && !res.ent.transient
	if keep {
		if s.late == nil {
			s.late = map[string]lateEntry{}
		}

		s.late[key] = lateEntry{ent: res.ent, pass: s.started}
	}

	s.mu.Unlock()

	if keep {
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

// latePasses is how many passes after the one that began it the answer of a slow read is kept for an object that the
// passes in between did not ask for (a flag set file that was unusable in them): the answer waits for the pass that
// asks for the object, and is dropped after that, so nothing piles up for an object that left the configuration.
const latePasses = 4

// lateEntry is the good answer of a slow read, with the number of the last pass that began when it arrived.
type lateEntry struct {
	ent  *entry
	pass uint64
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

// connSlow is the entry of an object that was not read in this pass because the reads of its connection are slow: the
// read was not started, or it was cut at its bound. The last good version stays, and the next pass reads the object
// before the ones it served.
func connSlow() *entry {
	return &entry{
		problem: problemf(
			flagsource.ReasonTimeout,
			"the read was not made in this pass: the reads of the connection are slow",
		),
		transient: true,
	}
}

// markUnread remembers that the object was not read (or was cut) in a pass, so that the next pass reads it first.
func (s *lane) markUnread(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.unread == nil {
		s.unread = map[string]uint64{}
	}

	s.unread[key] = s.started
}

// clearUnread forgets [lane.markUnread] for an object that answered.
func (s *lane) clearUnread(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.unread, key)
}

// timedOut is the entry of an object whose read reached its bound: a failed file like any other, with a reason of its
// own.
func (s *lane) timedOut() *entry {
	return &entry{
		problem:   problemf(flagsource.ReasonTimeout, "the read took longer than %s and still runs", s.readBound()),
		transient: true,
	}
}

func (s *lane) endRead(key, connection string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.reading, key)
	s.connReads[connection]--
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
