package polling

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// downAfter is the number of reads of one connection that fail in a way that a retry may fix, in one pass, after which
// the connection is taken as down for the rest of the pass. Fewer failures are problems of their objects: one object
// that a store cannot give now never stops the reads of the others. The first failure is reported in either case.
const downAfter = 3

// problem is why an object cannot be used: a fact about the object, worded for the log, never a value of it.
type problem struct {
	msg    string
	reason flagsource.Reason
}

// entry is one object read: the bytes and the markers that tell when it changed. The listMarker is the marker of the
// BYTES held (the one the Get that returned them carried, see [objectstore.Object.Marker]), never the marker of a
// listing that came before the Get: a listing and a Get are two requests, and a write or a stale replica can come
// between them. The object is read again until a listing says the marker of the bytes held.
type entry struct {
	problem *problem
	set     *flagsource.SetFile
	setErr  error
	// modified is the modification time that the store reported with the content; zero when it did not say.
	modified time.Time
	// digest is the digest of the body, and set and setErr its decoding as a flag set file: the work of the first pass
	// that asks (see [entry.ident] and [entry.setFile]). The entry never changes, so every later pass that holds it
	// again has both for free.
	digest     string
	listMarker string
	etag       string
	body       []byte
	digestOnce sync.Once
	setOnce    sync.Once
	// missing tells that the object does not exist; skipped, that this was known without asking for it.
	transient bool
	missing   bool
	skipped   bool
	// keyedOnly is [want.keyedOnly] of the read that returned the bytes (see [reusable]).
	keyedOnly bool
}

// want is one object a pass has to know. size is the size the listing gave, zero when it is not known; limit is the
// largest size the object may have.
type want struct {
	// old and floor are what the lane held of the object when its read began (see [lane.boundedRead]): a read that is
	// abandoned at its bound may still run, so it never looks at the state of the lane again.
	old   *entry
	floor time.Time
	ref   flagsource.Ref
	// scope is the source that listed the flag set file; zero for a file that no source lists.
	scope  flagsource.Scope
	kind   string
	marker string
	// modified is the modification time that the listing gave.
	modified time.Time
	// preset is the content of an object that no store holds: the flag set of the bootstrap file.
	preset []byte
	size   int64
	limit  int64
	// pass is the number of the pass that started the read, which may end after it.
	pass uint64
	// rank is the precedence of the source of a flag set file.
	rank int
	// absent tells that a listing of this pass says the object does not exist; skipMiss, that it was missing in an
	// earlier pass and is not asked for again yet.
	absent   bool
	probed   bool
	skipMiss bool
	// named tells that a source names this flag set file by its key, so that a missing object is a gone flag set file.
	named bool
	// keyedOnly tells that every flag set file that names the object had API keys when the pass asked for it; false for
	// a flag set file itself (see [reusable]).
	keyedOnly bool
}

// miss is a flag file that was not there: it is not asked for again until pass retryAt, if the flag set file that names
// it (by its marker) has not changed. The wait doubles each time, up to maxMissSkip passes.
type miss struct {
	marker   string
	retryAt  uint64
	interval uint64
}

// budget counts what one source has asked for in a pass, over its reads.
type budget struct {
	objects int
	bytes   int64
	over    bool
}

// budgets are the budgets of the sources of a pass, one for each: a source that passes its limits is over its budget
// for // the rest of the pass, and no other source is told. The flag set of the bootstrap file has a budget of its own.
type budgets struct {
	by         map[flagsource.Scope]*budget
	maxObjects int
	maxBytes   int64
	mu         sync.Mutex
}

// loadRun is the state of one loadAll: what the readers found, and the first failure.
type loadRun struct {
	stopped  chan struct{}
	results  map[string]*entry
	down     map[string]string
	failures map[string]int
	// tally is the count of answers and deadlines of the whole pass, shared by its two loads.
	tally *tally
	// panics are the connections that had an object whose read panicked, with the first such object (by name) of
	// the pass. A panic is a problem of that object, not of the connection: it is not counted in failures.
	panics   map[string]string
	firstErr error
	mu       sync.Mutex
	once     sync.Once
	// busy tells that an object waited a full bound for a reader slot without getting one: the rest of the pass does not
	// wait for a slot again.
	busy bool
}

// tally counts, for each connection, the objects of one pass (its flag set files and its flag files) whose read
// answered (a held answer of an object that needs no request included: its listing answered) and those whose read
// reached a deadline (the bound of the pass, or the start deadline) without an answer. It lives for one pass: no
// state survives it.
type tally struct {
	answered  map[string]int
	deadlined map[string]int
	mu        sync.Mutex
}

// readPanicError is the error of a read that panicked: the type of the panic value, never the value.
type readPanicError struct{ kind string }

// waitMark is how long an object has waited for a request: since is the number of the pass in which it first needed
// one, seen the number of the last pass that listed it.
type waitMark struct {
	since uint64
	seen  uint64
}

func problemf(reason flagsource.Reason, format string, args ...any) *problem {
	return &problem{reason: reason, msg: fmt.Sprintf(format, args...)}
}

// ident is what identifies the content of the entry in the signature of a state (see [identOf]); the digest of a
// body is computed once.
func (e *entry) ident(marker string) string {
	if len(e.body) == 0 {
		return identOf(e.body, marker)
	}

	e.digestOnce.Do(func() { e.digest = identOf(e.body, "") })

	return e.digest
}

// setFile is the body decoded as a flag set file, decoded once.
func (e *entry) setFile() (*flagsource.SetFile, error) {
	e.setOnce.Do(func() { e.set, e.setErr = flagsource.DecodeSetFile(e.body) })

	return e.set, e.setErr
}

// marker is the version marker of the object: the marker of its listing, or its ETag when it was not listed.
func (e *entry) marker() string {
	if e.listMarker != "" {
		return e.listMarker
	}

	return e.etag
}

// known tells that the object is known to be missing without asking for it.
func (w *want) known() bool { return w.absent || w.skipMiss }

func (w *want) cacheKey() string { return w.kind + "\x00" + w.ref.Connection + "\x00" + w.ref.Key }

func newBudgets(maxObjects int, maxBytes int64) *budgets {
	return &budgets{by: map[flagsource.Scope]*budget{}, maxObjects: maxObjects, maxBytes: maxBytes}
}

// take adds one object of size bytes to the budget of the source, and returns whether the source is still within its
// limits.
func (b *budgets) take(scope flagsource.Scope, size int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	held := b.by[scope]
	if held == nil {
		held = &budget{}
		b.by[scope] = held
	}

	held.objects++
	held.bytes += size

	if held.objects > b.maxObjects || held.bytes > b.maxBytes {
		held.over = true
	}

	return !held.over
}

// isOver tells whether the source passed its limits in this pass.
func (b *budgets) isOver(scope flagsource.Scope) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	held := b.by[scope]

	return held != nil && held.over
}

// overScopes are the sources that passed their limits, in the order of their names.
func (b *budgets) overScopes() []flagsource.Scope {
	b.mu.Lock()
	defer b.mu.Unlock()

	var out []flagsource.Scope

	for scope, held := range b.by {
		if held.over {
			out = append(out, scope)
		}
	}

	slices.SortFunc(out, func(a, c flagsource.Scope) int { return strings.Compare(a.String(), c.String()) })

	return out
}

// fail records the first failure and tells the feeder to stop.
func (r *loadRun) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.firstErr == nil {
		r.firstErr = err
	}

	r.once.Do(func() { close(r.stopped) })
}

// markDown records that a read of a connection failed in a way that a retry may fix. After [downAfter] failures the
// other reads of the pass on that connection are not made (see [downDetail]).
func (r *loadRun) markDown(connection, detail string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.failures[connection]++

	if _, ok := r.down[connection]; !ok {
		r.down[connection] = detail
	}
}

func newTally() *tally {
	return &tally{answered: map[string]int{}, deadlined: map[string]int{}}
}

// answer records that the read of an object of the connection answered.
func (t *tally) answer(connection string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.answered[connection]++
}

// deadline records that the read of an object of the connection reached a deadline without an answer. It does not mark
// the connection down by itself: one slow object is a problem of that object (see [tally.silent]).
func (t *tally) deadline(connection string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.deadlined[connection]++
}

// silent are the connections of which no read answered in the pass while some read reached a deadline, with the
// words for the pass: a store that answers nothing is told apart from one slow object. A connection in any of downs
// is down already and keeps its own words.
func (t *tally) silent(downs ...map[string]string) map[string]string {
	t.mu.Lock()
	defer t.mu.Unlock()

	out := map[string]string{}

	for connection, count := range t.deadlined {
		if t.answered[connection] > 0 || slices.ContainsFunc(downs, func(down map[string]string) bool {
			_, ok := down[connection]

			return ok
		}) {
			continue
		}

		out[connection] = fmt.Sprintf("no read answered before its deadline (%d objects took too long)", count)
	}

	return out
}

// notePanic records that the read of an object panicked. It does not count toward [downAfter]: the next objects of the
// connection are read. The pass reports it as trouble of the connection, with the object that sorts first, so that the
// text does not change from one pass to the next while the same objects panic.
func (r *loadRun) notePanic(connection, detail string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if prev, ok := r.panics[connection]; !ok || detail < prev {
		r.panics[connection] = detail
	}
}

// markBusy records that no reader slot came free within the bound.
func (r *loadRun) markBusy() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.busy = true
}

// isBusy tells that the pass already waited a full bound for a reader slot in vain.
func (r *loadRun) isBusy() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.busy
}

// downDetail says why the connection failed earlier in the pass; empty when it is not taken as down.
func (r *loadRun) downDetail(connection string) string {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.failures[connection] < downAfter {
		return ""
	}

	return r.down[connection]
}

func (r *loadRun) keep(key string, ent *entry) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.results[key] = ent
}

// readLoop reads the wants of the queue until it is closed.
func (s *lane) readLoop(ctx context.Context, queue <-chan *want, run *loadRun, bud *budgets) {
	for w := range queue {
		ent, err := s.readOne(ctx, w, run, bud)
		if err != nil {
			run.fail(fmt.Errorf("%w: read %s: %s", ErrPass, flagsource.Label(w.ref.String()), describe(err)))

			continue
		}

		// a source over its budget stops reading for itself alone: what it read is dropped with its flag sets
		bud.take(w.scope, int64(len(ent.body)))
		run.keep(w.cacheKey(), ent)
	}
}

// readOne reads one object. A failure that a retry may fix (the network, a 5xx, a limit of requests) is a problem of
// the object, so that it never stops the objects of the other connections; the connection is not asked again in this
// pass. Only a cancelled context fails the pass.
func (s *lane) readOne(ctx context.Context, w *want, run *loadRun, bud *budgets) (*entry, error) {
	if detail := run.downDetail(w.ref.Connection); detail != "" && w.preset == nil && !w.known() {
		return unavailable(detail), nil
	}

	if bud.isOver(w.scope) && w.preset == nil {
		return unavailable("the source is over its budget"), nil
	}

	ent, err := s.boundedRead(ctx, w, s.readBound(), run.isBusy())
	if err == nil {
		run.tally.answer(w.ref.Connection)

		return ent, nil
	}

	if errors.Is(err, errNoSlot) {
		run.markBusy()

		s.mu.Lock()
		s.unstarted = true
		s.mu.Unlock()

		return notStarted(), nil
	}

	if errors.Is(err, errReadBound) {
		s.otherFailed.Store(true)
		run.tally.deadline(w.ref.Connection)

		return s.timedOut(), nil
	}

	if panicked, isPanic := errors.AsType[*readPanicError](err); isPanic {
		s.otherFailed.Store(true)
		run.notePanic(w.ref.Connection, fmt.Sprintf("the read of %s panicked (%s)",
			flagsource.Label(w.ref.String()), panicked.kind))

		return unavailable("the read of this object panicked"), nil
	}

	if ctx.Err() != nil {
		return nil, err
	}

	if errors.Is(err, context.DeadlineExceeded) && s.startEnded() {
		// the start deadline ended the read of an object that did not answer: the same cause, and the same reason, as the
		// bound of the passes after the start (see timedOut), so that a hung file is not told twice with two reasons. The
		// connection is not marked down for it alone: the object is slow, and the connection is down when no read of it
		// answered in the pass (see [tally.silent]). A deadline of the store itself, before the start deadline or at a
		// later pass, is a failed read as it was.
		run.tally.deadline(w.ref.Connection)

		return startTimedOut(), nil
	}

	detail := "the store could not be read now (" + describe(err) + ")"
	run.markDown(w.ref.Connection, detail)

	return unavailable(detail), nil
}

func (e *readPanicError) Error() string { return "flag source read: panic recovered (" + e.kind + ")" }

func (*readPanicError) Unwrap() error { return panicguard.ErrPanic }

// guardedRead is [lane.read] under a recover: a panic of a store is the failed read of that object only (not a fault
// of its connection, see [loadRun.notePanic]): the object is unavailable and the last good content of its flag sets
// keeps serving. The stack is logged when the object starts to panic, or panics with another type; the first read
// that works again after it is logged too, so a store that panics on one object on every pass writes two records.
func (s *lane) guardedRead(ctx context.Context, w *want) (*entry, error) {
	key := w.cacheKey()

	var ent *entry

	var err error

	func() {
		defer func() {
			value := recover()
			if value == nil {
				return
			}

			kind := fmt.Sprintf("%T", value)
			ent, err = nil, &readPanicError{kind: kind}

			if s.panicChanged(key, kind) {
				panicguard.Report(logctx.With(ctx, s.log), "flag source read", value)
			}
		}()

		ent, err = s.read(ctx, w)
	}()

	if err == nil && s.panickedBefore(key) {
		s.log.LogAttrs(ctx, slog.LevelInfo, "flag source: an object whose read panicked is read again",
			slog.String("object", flagsource.Label(w.ref.String())))
	}

	return ent, err
}

// panicChanged records that the read of an object panicked with a type of value, and reports whether that is news: the
// first panic of the object, or another type than the one before.
func (s *lane) panicChanged(key, kind string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.panicked[key] == kind {
		return false
	}

	if s.panicked == nil {
		s.panicked = map[string]string{}
	}

	s.panicked[key] = kind

	return true
}

// panickedBefore forgets that the read of an object panicked, and reports whether it had.
func (s *lane) panickedBefore(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := s.panicked[key]
	delete(s.panicked, key)

	return ok
}

// unavailable is the entry of an object that could not be read now.
func unavailable(detail string) *entry {
	return &entry{problem: problemf(flagsource.ReasonUnavailable, "%s", detail), transient: true}
}

// pickWants chooses the one want that is read for each object: a read that is due wins over one that waits for a
// missing object, so a flag set file whose marker changed is not held back by another that names the same object.
func pickWants(wants []want) map[string]int {
	pick := map[string]int{}

	for i := range wants {
		key := wants[i].cacheKey()
		if prev, ok := pick[key]; !ok || (wants[prev].known() && !wants[i].known()) {
			pick[key] = i
		}
	}

	return pick
}

// readOrder is the order the pass starts its reads in: the objects that have waited longest for a request first, the
// listing's order among equals (a stable sort, so it is deterministic). Without it the objects early in the listing
// take every reader that comes free, and a store slower than the objects change never serves the late ones. An object
// gets its mark when it first needs a request ([asks]) and keeps it until a read of it starts ([lane.startedRead]), so
// a read that was not started, failed or was cut keeps its place. An object that needs no request is answered at once,
// takes no reader, and comes first. Marks are dropped by [lane.dropMarks] at the end of the pass, which has two stages.
func (s *lane) readOrder(wants []want, pick map[string]int) []int {
	order := make([]int, 0, len(pick))

	for i := range wants {
		if pick[wants[i].cacheKey()] == i {
			order = append(order, i)
		}
	}

	since := make(map[string]uint64, len(order))

	s.mu.Lock()

	if s.waiting == nil {
		s.waiting = map[string]waitMark{}
	}

	for _, i := range order {
		key := wants[i].cacheKey()
		probe := wants[i]
		probe.old = reusable(s.cache[key], &probe)

		if !asks(&probe) {
			delete(s.waiting, key)

			continue
		}

		mark, held := s.waiting[key]
		if !held {
			mark.since = s.started
		}

		mark.seen = s.started
		s.waiting[key] = mark
		since[key] = mark.since
	}

	s.mu.Unlock()

	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Compare(since[wants[a].cacheKey()], since[wants[b].cacheKey()])
	})

	return order
}

// startedRead clears the mark of an object whose read starts.
func (s *lane) startedRead(key string) {
	s.mu.Lock()
	delete(s.waiting, key)
	s.mu.Unlock()
}

// dropMarks drops the marks of the objects that the pass did not list in either stage, so the marks never outnumber
// the objects of the last pass.
func (s *lane) dropMarks() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, mark := range s.waiting {
		if mark.seen != s.started {
			delete(s.waiting, key)
		}
	}
}

// loadAll reads the objects of wants whose marker moved, with several readers, and keeps what it read for the next
// pass, also when the pass fails: the next pass does not read it again. The result is by cache key; a problem of an
// object (a failed read of a connection included) is in its entry, and the connections that failed are the second
// result; a passed limit or a cancelled context is the error. reads counts the answers and the deadlines of the pass.
func (s *lane) loadAll(
	ctx context.Context,
	wants []want,
	bud *budgets,
	reads *tally,
) (map[string]*entry, map[string]string, error) {
	run := &loadRun{
		stopped: make(chan struct{}), results: make(map[string]*entry, len(wants)), down: map[string]string{},
		failures: map[string]int{}, panics: map[string]string{}, tally: reads,
	}
	queue := make(chan *want)

	var wg sync.WaitGroup

	for range min(s.cfg.Concurrency, max(len(wants), 1)) {
		wg.Go(func() { s.readLoop(ctx, queue, run, bud) })
	}

	pick := pickWants(wants)
	order := s.readOrder(wants, pick)

feed:
	for _, i := range order {
		select {
		case queue <- &wants[i]:
		case <-run.stopped:
			break feed
		case <-ctx.Done():
			break feed
		}
	}

	close(queue)
	wg.Wait()

	for key, ent := range run.results {
		if !ent.transient {
			s.cache[key] = ent
			s.markValidated(key)
		}
	}

	if ctx.Err() != nil {
		return nil, nil, fmt.Errorf("pass interrupted: %w", ctx.Err())
	}

	for connection, detail := range run.panics {
		if _, down := run.down[connection]; !down {
			run.down[connection] = detail
		}
	}

	return run.results, run.down, run.firstErr
}

// read is the entry of a want: the preset content of the flag set of the bootstrap file, or what load reads.
func (s *lane) read(ctx context.Context, w *want) (*entry, error) {
	if w.preset != nil {
		return &entry{listMarker: w.marker, body: w.preset}, nil
	}

	return s.load(ctx, w, w.old)
}

// held tells that the entry that the lane holds is the object: its marker is the one of the listing, or this round
// already read or revalidated it (a store whose listing has no marker would otherwise have each pass of a cut round pay
// again for the files of the pass before).
func (s *lane) held(w *want, old *entry) bool {
	if old == nil {
		return false
	}

	return (w.marker != "" && old.listMarker == w.marker) || s.isValidated(w.cacheKey())
}

// load reads one object when its marker moved. A missing, empty, refused, over-sized or unstable object is a problem of
// the object (an entry that is not cached); a failure of the store itself is the error.
func (s *lane) load(ctx context.Context, w *want, old *entry) (*entry, error) {
	if w.known() {
		return &entry{
			problem:   problemf(flagsource.ReasonNotFound, "the object does not exist"),
			transient: true, missing: true, skipped: !w.probed,
		}, nil
	}

	if s.held(w, old) {
		return old, nil
	}

	if w.size > w.limit {
		return &entry{
			problem:   problemf(flagsource.ReasonTooLarge, "the object is over %d bytes", w.limit),
			transient: true,
		}, nil
	}

	backend := s.backends[w.ref.Connection]
	req := objectstore.GetRequest{Key: w.ref.Key, Limit: w.limit}

	if old != nil {
		req.ETag = old.etag
	}

	obj, keep, err := s.fetch(ctx, backend, w, old, req)
	if keep != nil {
		return keep, nil
	}

	switch {
	case err != nil:
		return unreadable(err, w.limit)
	case len(obj.Bytes) == 0:
		return &entry{problem: problemf(flagsource.ReasonEmpty, "the object is empty"), transient: true}, nil
	}

	if backend.ReadTwice {
		stable, unstable, readErr := s.changedWhileRead(ctx, backend, w, obj.Bytes)
		if !stable {
			return unstable, readErr
		}
	}

	return &entry{
		listMarker: obj.Marker, etag: obj.ETag, body: obj.Bytes, modified: obj.Modified, keyedOnly: w.keyedOnly,
	}, nil
}

// fetch reads the object, conditionally when a held entry has an ETag. It returns the entry to use instead of the read
// (keep) when there is one:
//   - A "not modified" answer says that the bytes held are current. When the marker of those bytes is not known, or no
//     listing was made, the answer proves nothing more and the held entry stays.
//   - Otherwise the listing says another marker than the bytes held: the listing came later than the answer, or the
//     answer came from a replica that is behind. Neither may make the old bytes the newest state under the marker of
//     the listing, so the object is read whole, and its marker comes with its bytes.
//   - A read that [staleRead] refuses is a problem of this pass.
func (s *lane) fetch(
	ctx context.Context, backend Backend, w *want, old *entry, req objectstore.GetRequest,
) (objectstore.Object, *entry, error) {
	ctx, endRequest := s.request(ctx)
	defer endRequest()

	ctx = objectstore.WithRereadCounter(ctx, &s.rereads)
	disagreed := false

	obj, err := backend.Store.Get(ctx, req)

	s.noteOf(w.pass, err)

	if errors.Is(err, objectstore.ErrNotModified) && old != nil {
		if old.listMarker == "" || w.marker == "" {
			return objectstore.Object{}, old, nil
		}

		// the "not modified" answer contradicts the listing: one disagreement, whatever the whole read brings
		disagreed = true

		if s.readEnded(ctx) {
			return objectstore.Object{}, nil, wrapGet(errReadEnded)
		}

		req.ETag = ""
		obj, err = backend.Store.Get(ctx, req)

		s.noteOf(w.pass, err)
	}

	stale := false

	if err == nil {
		var other bool

		stale, other = staleRead(w, old, w.floor, &obj)
		disagreed = disagreed || other
	}

	if disagreed {
		s.disagreed.Add(1)
	}

	if stale {
		return objectstore.Object{}, unavailable("the store answered with an older version than its listing named"), nil
	}

	s.countExhausted(err)

	return obj, nil, wrapGet(err)
}

// countExhausted counts a read that ended because the store gave up on a value that kept changing.
func (s *lane) countExhausted(err error) {
	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	if ok && fetch.Reason == objectstore.ReasonChanging {
		s.rereadsExhausted.Add(1)
	}
}

// staleRead tells that a read is not the object the listing named (the second result) and that it is provably older
// than what the lane knows (the first), so that it must not be applied: a replica that is behind answers with a
// version that was already delivered, and delivering it again would make the consumer go back (the newest state wins).
// A refused read is a problem of this pass only (as when the store fails): the consumer keeps the version it has. The
// entry that was held is not cached again, since an entry that is a problem is not kept (see [lane.loadAll]), so the
// next pass reads the object whole and the date of the listing protects again.
//
// What the lane knows is the date of the bytes it holds (kept as a floor while reads are refused, since the refused
// entry leaves the cache) and the date that the listing gave for the object. The rule, in
// full:
//   - A read whose marker is the listing's is the object the listing named: it is always applied. A restore of an old
//     file arrives this way, whatever its date (a file store keeps the old modification time).
//   - A read with another marker is a disagreement ([flagsource.Stats.Disagreements]). It is refused when its date is
//     known and is before the date of the bytes held or before the date of the listing.
//   - A read with another marker and no usable dates is applied: a store that can never make the two markers equal
//     must not freeze on its old bytes for ever. The stores that give no date on a read are Redis (and a store of a
//     test); the others (S3, Google, Azure, file) date the bytes of a read. This is the one window left: bounded to
//     stores without dates, and to a write inside one tick of the date of the store.
func staleRead(w *want, old *entry, floor time.Time, obj *objectstore.Object) (bool, bool) {
	if w.marker == "" || obj.Marker == w.marker {
		return false, false
	}

	if obj.Modified.IsZero() {
		return false, true
	}

	known := w.modified
	if old != nil && old.modified.After(known) {
		known = old.modified
	}

	if floor.After(known) {
		known = floor
	}

	return obj.Modified.Before(known), true
}

// wrapGet adds the step to the error of a read; the sentinels and the typed error stay matchable.
func wrapGet(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("get: %w", err)
}

// changedWhileRead reads the object a second time and compares: a writer that is still writing changes the bytes
// between the two reads. It tells whether the two agree, and when they do not, the entry or error of the object.
func (s *lane) changedWhileRead(ctx context.Context, backend Backend, w *want, first []byte) (bool, *entry, error) {
	ctx, endRequest := s.request(ctx)
	defer endRequest()

	if s.readEnded(ctx) {
		return false, nil, fmt.Errorf("read: %w", errReadEnded)
	}

	again, getErr := backend.Store.Get(ctx, objectstore.GetRequest{Key: w.ref.Key, Limit: w.limit})

	s.noteOf(w.pass, getErr)

	if getErr != nil {
		ent, readErr := unreadable(getErr, w.limit)

		return false, ent, readErr
	}

	if !bytes.Equal(again.Bytes, first) {
		return false, &entry{
			problem: problemf(flagsource.ReasonUnstable, "the object changed while it was read"), transient: true,
		}, nil
	}

	return true, nil, nil
}

// unreadable maps the failure of a read. What a read fails for because of the object that one flag set file named (it
// is missing, too large, or the store refuses the key or the access) is a problem of that file; a failure that a retry
// can fix (the network, a 5xx, throttling) is returned as an error, and [Source.readOne] makes it a problem of
// the object that does not stop the others.
func unreadable(err error, limit int64) (*entry, error) {
	switch {
	case errors.Is(err, objectstore.ErrNotFound):
		return &entry{
			problem: problemf(flagsource.ReasonNotFound, "the object does not exist"), transient: true, missing: true,
		}, nil
	case errors.Is(err, objectstore.ErrTooLarge):
		return &entry{
			problem:   problemf(flagsource.ReasonTooLarge, "the object is over %d bytes", limit),
			transient: true,
		}, nil
	}

	if errors.Is(err, ratelimit.ErrRateLimited) {
		problem := problemf(flagsource.ReasonUnavailable, "%s", urlredact.ErrorText(err))

		return &entry{problem: problem, transient: true}, nil
	}

	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	if ok && !fetch.Retryable {
		return &entry{
			problem: problemf(
				flagsource.ReasonRefused,
				"the store refuses the object (%s)",
				fetch.Reason,
			),
			transient: true,
		}, nil
	}

	return nil, fmt.Errorf("read: %w", err)
}

// describe says what failed without repeating anything the store put in its error: the reason and the cause kind.
func describe(err error) string {
	switch {
	case errors.Is(err, objectstore.ErrNotFound):
		return "not found"
	case errors.Is(err, objectstore.ErrTooLarge):
		return "too large"
	case errors.Is(err, ErrTooManyKeys):
		return "too many keys under the prefix"
	case errors.Is(err, ratelimit.ErrRateLimited):
		return "request rate limit reached"
	}

	if fetch, ok := errors.AsType[*objectstore.FetchError](err); ok {
		if fetch.Reason == objectstore.ReasonLoading {
			return "the server is still loading its dataset"
		}

		if fetch.Reason == objectstore.ReasonChanging {
			return "the key kept changing while it was read"
		}

		return fetch.Reason
	}

	return "failed"
}
