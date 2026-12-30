package polling

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// defaultLaneKey is the key of the lane of the flag set of the bootstrap file.
const defaultLaneKey = "$default"

// Source is the polling change source. It implements [flagsource.Source].
//
// [Source.Run] gives each place to look at (each entry of the sources, and the flag set of the bootstrap file) a loop
// of
// its own, a lane: one pass at a time, on its own schedule and backoff. A place that hangs or fails holds only its own
// lane, never the flag sets of the other places.
type Source struct {
	// lanesUp is closed, and replaced, when [Source.Run] has made its lanes.
	lanesUp chan struct{}
	// def is the flag set of the bootstrap file, nil when the file has none.
	def *flagsource.SetFile
	// lanes are the loops that [Source.Run] runs, by key; whole is the lane of [Source.Poll], which looks at every place
	// in one pass.
	lanes map[string]*lane
	whole *lane
	views map[string]*laneView
	// files is what the outlet sent of each flag set file; seq counts what it sent. Written under emitMu and mu.
	files    map[flagsource.Ref]*sentFile
	backends map[string]Backend
	reshape  chan struct{}
	now      func() time.Time
	// elapsed reads the time that the pacing of nudges is measured on (see [Source.base])
	elapsed func() time.Time
	// base is the elapsed time at which the source was made: nudge times are counted from it
	base    time.Time
	log     *slog.Logger
	sources []SourceSpec
	stats   flagsource.Stats
	cfg     Config
	// seq counts the states that the outlet sent and the changes of the places to look at: a pass notes it when it
	// starts. shaped is its value after the last change of the places: what a pass that started before it saw is old.
	seq atomic.Uint64
	// disagreed counts the objects whose read did not give the marker of the listing, once for each pass.
	disagreed atomic.Uint64
	// rereads counts the reads that the stores repeated because a value changed while it was read; rereadsExhausted the
	// object reads that ended because it kept changing, once for each object and pass.
	rereads          atomic.Uint64
	rereadsExhausted atomic.Uint64
	shaped           uint64
	// defRev counts the changes of def: the marker of its flag set file.
	defRev uint64
	// emitMu orders what the lanes send: the events of a lane and the end of its pass go out together.
	emitMu sync.Mutex
	mu     sync.Mutex
	// running tells that a [Source.Run] runs.
	running atomic.Bool
}

// laneSet is the lanes that a [Source.Run] has started.
type laneSet struct {
	src     *Source
	out     *merged
	cancels map[string]*laneRun
	failed  chan error
	wg      sync.WaitGroup
}

// laneRun is a lane that runs.
type laneRun struct {
	lane   *lane
	cancel context.CancelFunc
	done   chan struct{}
}

// New returns a source. It makes no request.
func New(cfg *Config) (*Source, error) {
	conf := *cfg
	conf.withDefaults()

	sources, err := normalize(conf.Sources, conf.Backends)
	if err != nil {
		return nil, err
	}

	// the lines of the passes carry component=flagsource, the word of the span of a pass
	logger := logctx.Component(nilguard.LoggerOrDiscard(conf.Logger), tracing.ComponentFlagSource)

	nowFn, elapsedFn := conf.Now, conf.Now
	if nowFn == nil {
		nowFn, elapsedFn = clock.Now, clock.Mono
	}

	src := &Source{
		log:      logger,
		backends: conf.Backends,
		cfg:      conf,
		now:      nowFn,
		elapsed:  elapsedFn,
		base:     elapsedFn(),
		def:      conf.Default,
		sources:  sources,
		lanes:    map[string]*lane{},
		views:    map[string]*laneView{},
		files:    map[flagsource.Ref]*sentFile{},
		reshape:  make(chan struct{}, 1),
		lanesUp:  make(chan struct{}),
	}
	src.whole = newLane(src, "", flagsource.Scope{}, nil)
	src.whole.whole = true

	return src, nil
}

// SetSources replaces the places to look. The next pass uses them. Sources that name a connection the source does not
// have, or a connection that cannot list, are refused and nothing changes. It tells whether the places are not the ones
// it had: a caller that asks for a pass because of a change asks only then.
func (s *Source) SetSources(sources []SourceSpec) (bool, error) {
	next, err := normalize(sources, s.backends)
	if err != nil {
		return false, err
	}

	s.mu.Lock()
	changed := !slices.Equal(s.sources, next)
	s.sources = next

	if changed {
		s.shaped = s.seq.Add(1)
	}

	s.mu.Unlock()

	if changed {
		s.reshaped()
	}

	return changed, nil
}

// SetDefault replaces the flag set of the `flags` section of the bootstrap file (nil removes it). It tells whether it
// differs from the one the source had.
func (s *Source) SetDefault(def *flagsource.SetFile) bool {
	s.mu.Lock()

	changed := !reflect.DeepEqual(s.def, def)
	if changed {
		s.defRev++
	}

	hadDefault := s.def != nil
	s.def = def

	if hadDefault != (def != nil) {
		s.shaped = s.seq.Add(1)
	}

	s.mu.Unlock()

	if hadDefault != (def != nil) {
		s.reshaped()
	}

	return changed
}

// Nudge implements [flagsource.Source]: it asks for a pass now, of every place. A nudge is the evidence of a change, so
// a place that waits after a failed pass is woken too (see [lane.nudged]).
func (s *Source) Nudge() bool {
	s.mu.Lock()
	targets := s.targets()
	s.mu.Unlock()

	taken := false

	for _, one := range targets {
		if one.nudged() {
			taken = true
		}
	}

	return taken
}

// NudgeConnection asks for a pass now of the places that read from the connection, and of no other: a watch of one
// connection (a ConfigMap, a collection) costs no request of the places that look elsewhere. A place reads from a
// connection when a source of it names the connection, when it read an object of it in its last passes (a flag set
// file may name the files of any connection), and always the flag set of the bootstrap file, whose files may be on any
// connection. Like [Source.Nudge] it never blocks, and it reports whether a place took it.
func (s *Source) NudgeConnection(connection string) bool {
	s.mu.Lock()
	targets := s.targets()
	s.mu.Unlock()

	taken := false

	for _, one := range targets {
		if one.reads(connection) && one.nudged() {
			taken = true
		}
	}

	return taken
}

// Refresh implements [flagsource.Source]: it runs a pass of every place that starts after the call, and returns when
// they all ended, with the result of that pass of each place. When [Source.Run] stops before they ended it returns an
// error that wraps [ErrStopped].
//
// A lane keeps the results of its last 64 passes: a call that waited so long for another place that its own pass of
// this lane is older than that gets the error of the lane's last pass instead.
//
// A place that waits because its store asked it to does not hold the call: the call gets a [WaitingError] with the
// time, and the pass starts when the wait ends.
//
// A place that hangs holds the call until its pass ends or ctx does: the other places are not held back in their own
// schedule. Before [Source.Run] has made its lanes it waits for the pass of [Source.Poll] or for the first pass of the
// lanes of Run, as it always did. It waits for the sources that exist when it is called: the lanes are made by
// [Source.Run] only, so a source that [Source.SetSources] just added is read by the next pass ([Source.Nudge]), and a
// Refresh at once may return before it.
func (s *Source) Refresh(ctx context.Context) error { return s.refreshPlaces(ctx, nil, false) }

// RefreshFiles is [Source.Refresh] for the places that hold the flag set files: it runs a pass of the places that
// contain one of the files, and no other. A place that is shared by several of the files has one pass. Where no place
// contains any of the files (a flag set that no running place lists), or none is given, it is a [Source.Refresh] of
// every place.
//
// A place is asked for a pass at most once per [Config.RefreshInterval], however many calls and flag sets share it: a
// call that finds the interval of a place running waits for its end and shares the pass that then starts with the
// calls that waited for it. Like [Source.Refresh], the pass that answers a call started after the call arrived.
func (s *Source) RefreshFiles(ctx context.Context, files []flagsource.Ref) error {
	return s.refreshPlaces(ctx, files, s.cfg.RefreshInterval > 0)
}

// holding are the lanes that contain one of the files, in the order of lanes; all of them when none does.
func holding(lanes []*lane, files []flagsource.Ref) []*lane {
	if len(files) == 0 {
		return lanes
	}

	var out []*lane

	for _, one := range lanes {
		if slices.ContainsFunc(files, one.scope.Contains) {
			out = append(out, one)
		}
	}

	if len(out) == 0 {
		return lanes
	}

	return out
}

// resultOf is the error of the pass with the number, which has ended; the lock is held. A pass that is too old to be
// remembered answers with the last error.
func (s *lane) resultOf(need uint64) error {
	err, ok := s.results[need]
	if !ok {
		err = s.lastErr
	}

	if err != nil && (errors.Is(err, context.Canceled) || s.isHalted()) {
		// the pass was cut short by the stop of Run (the context of a lane ends before Run tells its lanes), or it failed
		// before the stop: say that Run stopped
		return fmt.Errorf("%w: %w", ErrStopped, err)
	}

	return err
}

// waitEndedOrLanes waits until the lane has ended the pass with the number, or until ready is closed (the lanes of Run
// exist). It tells which one came.
func (s *lane) waitEndedOrLanes(ctx context.Context, need uint64, ready <-chan struct{}) (bool, error) {
	for {
		s.mu.Lock()
		if s.ended >= need {
			err := s.resultOf(need)
			s.mu.Unlock()

			return false, err
		}

		ended := s.endCh
		s.mu.Unlock()

		select {
		case <-ended:
		case <-ready:
			return true, nil
		case <-ctx.Done():
			return false, fmt.Errorf("polling: refresh: %w", context.Cause(ctx))
		}
	}
}

// waitEnded waits until the lane has ended the pass with the number, and returns the error of that pass. It stops
// waiting for a lane that is retired (that lane never starts the pass), and for a lane whose Run stopped.
func (s *lane) waitEnded(ctx context.Context, need uint64) error {
	for {
		s.mu.Lock()
		if s.ended >= need {
			err := s.resultOf(need)
			s.mu.Unlock()

			return err
		}

		if until := s.reportedUntil(); !until.IsZero() && s.started < need {
			s.mu.Unlock()

			return &WaitingError{Until: until}
		}

		ended := s.endCh
		s.mu.Unlock()

		select {
		case <-ended:
		case <-s.retired:
			return nil
		case <-s.halted:
			// the pass may have ended at the same moment: select takes either, and a refresh that completed has its result
			return s.resultAfterStop(ctx, need)
		case <-ctx.Done():
			return fmt.Errorf("polling: refresh: %w", context.Cause(ctx))
		}
	}
}

// resultAfterStop is the answer of a Refresh that sees the stop of Run: the result of its pass when that pass ended;
// the stop at once when the pass is still reading (a read may not end with the stop); and, when the pass is delivering
// what it read (that ends with the consumer or the context), the result of the pass once it ended.
func (s *lane) resultAfterStop(ctx context.Context, need uint64) error {
	for {
		s.mu.Lock()
		if s.ended >= need {
			err := s.resultOf(need)
			s.mu.Unlock()

			return err
		}

		if s.delivering < need {
			s.mu.Unlock()

			return ErrStopped
		}

		ended := s.endCh
		s.mu.Unlock()

		select {
		case <-ended:
		case <-ctx.Done():
			return fmt.Errorf("polling: refresh: %w", context.Cause(ctx))
		}
	}
}

// isHalted tells that the [Source.Run] that made the lane stopped.
func (s *lane) isHalted() bool {
	select {
	case <-s.halted:
		return true
	default:
		return false
	}
}

// isRetired tells that the lane was stopped because its place is not looked at any more.
func (s *lane) isRetired() bool {
	select {
	case <-s.retired:
		return true
	default:
		return false
	}
}

// Stats implements [flagsource.Source].
func (s *Source) Stats() flagsource.Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := s.stats
	out.Disagreements = s.disagreed.Load()
	out.Rereads = s.rereads.Load()
	out.RereadsExhausted = s.rereadsExhausted.Load()
	lanes := s.sortedLanes()

	var failedAt time.Time

	for _, one := range slices.Concat(lanes, []*lane{s.whole}) {
		if !one.runningSince.IsZero() {
			out.Running++
		}

		out.SlowReads += one.slowRunning
		out.SlowObjects += len(one.slowLogged)

		if one.errMsg != "" && !one.errAt.Before(failedAt) {
			out.LastError, out.LastErrorAt, failedAt = one.errMsg, one.errAt, one.errAt
		}
	}

	for _, one := range lanes {
		out.Sources = append(out.Sources, flagsource.SourceStats{
			Source: one.label(), Attempts: one.started, Running: !one.runningSince.IsZero(),
			RunningSince: one.runningSince,
		})
	}

	return out
}

// Run implements [flagsource.Source]: it runs a lane for each place to look at until ctx is done, and returns nil then.
// The places can change while it runs ([Source.SetSources]): the lanes follow.
// A second Run while one runs returns [ErrRunning]; a schedule the poller refuses (a negative interval) is returned,
// never dropped: a loop that does not run must not be silent.
func (s *Source) Run(ctx context.Context, out chan<- flagsource.Event) error {
	if !s.running.CompareAndSwap(false, true) {
		return ErrRunning
	}

	defer s.running.Store(false)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	run := &laneSet{src: s, out: &merged{src: s, out: out}, cancels: map[string]*laneRun{}, failed: make(chan error, 1)}

	defer run.stopAll()

	for {
		run.follow(ctx)

		select {
		case <-ctx.Done():
			return nil
		case err := <-run.failed:
			return err
		case <-s.reshape:
		}
	}
}

// follow starts the lanes of the places that are not looked at yet, and ends the ones of the places that are gone.
func (ls *laneSet) follow(ctx context.Context) {
	ls.src.mu.Lock()
	want := ls.src.desired()
	ls.src.mu.Unlock()

	keep := make(map[string]struct{}, len(want))
	for _, one := range want {
		keep[one.key] = struct{}{}
	}

	for key, started := range ls.cancels {
		if _, ok := keep[key]; ok {
			continue
		}

		ls.src.mu.Lock()
		delete(ls.src.lanes, key)
		ls.src.mu.Unlock()

		close(started.lane.retired)
		started.cancel()
		<-started.done

		ls.src.retire(ctx, started.lane, ls.out)
		delete(ls.cancels, key)
	}

	// the lanes that run keep their cached state: they look again at once, because the order of the sources or the
	// flag set of the bootstrap file may have moved a flag set file to them
	for _, started := range ls.cancels {
		started.lane.wake()
	}

	for _, one := range want {
		if _, ok := ls.cancels[one.key]; ok {
			continue
		}

		laneCtx, cancel := context.WithCancel(ctx)
		started := &laneRun{lane: one, cancel: cancel, done: make(chan struct{})}
		ls.cancels[one.key] = started

		ls.wg.Go(func() {
			defer close(started.done)

			err := one.loop(laneCtx, ls.out)
			if err != nil {
				select {
				case ls.failed <- err:
				default:
				}
			}
		})
	}

	ls.src.mu.Lock()
	close(ls.src.lanesUp)
	ls.src.lanesUp = make(chan struct{})
	ls.src.mu.Unlock()
}

// stopAll ends every lane and waits for them: no read is left when Run returns.
func (ls *laneSet) stopAll() {
	// a Refresh that waits is told before the lanes end (a read that ignores its context holds them): it takes the result
	// of a pass that ended or is delivering, and the stop otherwise
	for _, started := range ls.cancels {
		close(started.lane.halted)
		started.cancel()
	}

	ls.wg.Wait()

	ls.src.mu.Lock()
	ls.src.lanes = map[string]*lane{}
	ls.src.mu.Unlock()

	ls.src.emitMu.Lock()
	ls.src.views = map[string]*laneView{}
	ls.src.forgetFiles()
	ls.src.emitMu.Unlock()
}

// Poll runs one pass over every place and sends its events on out, in one batch. It is what a caller uses when it wants
// one pass of its own: [Source.Run] runs a lane for each place instead. A failed pass sends nothing and returns an
// error
// that wraps [ErrPass].
func (s *Source) Poll(ctx context.Context, out chan<- flagsource.Event) error {
	return s.whole.runPass(ctx, &direct{out: out})
}

// waitSlot waits until the time at, which is not later than the interval of a place away.
func (s *Source) waitSlot(ctx context.Context, at time.Time) error {
	delay := at.Sub(s.now())
	if delay <= 0 {
		return nil
	}

	// not the scheduler of the passes: that one is the seam of the loops, and the interval of a place is not a poll
	err := poller.Wait(ctx, delay, nil)
	if err != nil {
		return fmt.Errorf("polling: refresh: %w", err)
	}

	return nil
}

// askFree asks the places that have no interval running at once, in the step that reads their interval, so that two
// callers that arrive together cannot both find a place free. It returns, for each of the other places, the time that
// its interval ends, and the zero time for the places that it asked.
func (s *Source) askFree(ctx context.Context, targets []*lane, need []uint64) []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	slots := make([]time.Time, len(targets))

	for i, one := range targets {
		if next := one.askedAt.Add(s.cfg.RefreshInterval); next.After(now) {
			slots[i] = next

			continue
		}

		need[i] = s.askPlace(ctx, one, now)
	}

	return slots
}

// askInTurn asks every place for a pass when its own slot comes: the one that is free is not held back by a place that
// is not. need gets the number of the pass that answers the call on each place.
func (s *Source) askInTurn(ctx context.Context, targets []*lane, need []uint64) error {
	slots := s.askFree(ctx, targets, need)
	order := make([]int, 0, len(targets))

	for i := range targets {
		if !slots[i].IsZero() {
			order = append(order, i)
		}
	}

	slices.SortStableFunc(order, func(a, b int) int { return slots[a].Compare(slots[b]) })

	for _, i := range order {
		if s.askWaiting(ctx, targets[i], &need[i]) {
			continue
		}

		err := s.waitSlot(ctx, slots[i])
		if err != nil {
			return err
		}

		s.mu.Lock()
		need[i] = s.askPlace(ctx, targets[i], slots[i])
		s.mu.Unlock()
	}

	return nil
}

// askWaiting asks a lane that is in an asked wait at once, without a slot: the call is told that the lane waits.
func (s *Source) askWaiting(ctx context.Context, one *lane, need *uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if one.askedUntil.IsZero() {
		return false
	}

	*need = one.started + 1

	one.wakeFor(ctx)

	return true
}

// askPlace wakes the lane for the call that waited for the slot, unless a call that waited for the same slot did, and
// returns the number of the pass that answers the call. The caller holds the lock.
func (s *Source) askPlace(ctx context.Context, one *lane, slot time.Time) uint64 {
	if !one.askedAt.Before(slot) {
		return one.askedNeed
	}

	one.askedAt, one.askedNeed = s.now(), one.started+1

	one.wakeFor(ctx)

	return one.askedNeed
}

func (s *Source) refreshPlaces(ctx context.Context, files []flagsource.Ref, throttled bool) error {
	s.mu.Lock()
	targets := holding(s.targets(), files)
	s.mu.Unlock()

	need := make([]uint64, len(targets))

	if throttled {
		err := s.askInTurn(ctx, targets, need)
		if err != nil {
			return err
		}
	}

	s.mu.Lock()

	if !throttled {
		// the call is made under the lock that a pass takes when it starts: the pass that starts after it is the one
		// that answers it, and the one that started before it is not mistaken for it
		for i, one := range targets {
			need[i] = one.started + 1

			one.wakeFor(ctx)
		}
	}

	ready := s.lanesUp
	idle := len(s.lanes) == 0
	s.mu.Unlock()

	if idle {
		// no lane runs: the lane of Poll answers, or the lanes that Run makes (their first pass)
		lanes, err := s.whole.waitEndedOrLanes(ctx, need[0], ready)
		if !lanes {
			return err
		}

		s.mu.Lock()
		targets = holding(s.sortedLanes(), files)
		s.mu.Unlock()

		if len(targets) == 0 {
			// Run made its lanes and stopped before this call looked at them
			return ErrStopped
		}

		need = slices.Repeat([]uint64{1}, len(targets))
	}

	var first error

	for i, one := range targets {
		err := one.waitEnded(ctx, need[i])
		if ctx.Err() != nil {
			return fmt.Errorf("polling: refresh: %w", context.Cause(ctx))
		}

		if one.isRetired() {
			// its place is not looked at any more: what its last pass said is no answer to the call
			continue
		}

		if err != nil && first == nil {
			first = err
		}
	}

	return first
}

// reshaped tells [Source.Run] that the places to look at changed.
func (s *Source) reshaped() {
	select {
	case s.reshape <- struct{}{}:
	default:
	}
}

// targets are the lanes that a request for a pass reaches: the ones that run, or the lane of [Source.Poll] when none
// does. The caller holds the lock.
func (s *Source) targets() []*lane {
	if len(s.lanes) == 0 {
		return []*lane{s.whole}
	}

	return s.sortedLanes()
}

// sortedLanes are the lanes of [Source.Run] in the order of their keys. The caller holds the lock.
func (s *Source) sortedLanes() []*lane {
	out := make([]*lane, 0, len(s.lanes))
	for _, one := range s.lanes {
		out = append(out, one)
	}

	slices.SortFunc(out, func(a, b *lane) int { return strings.Compare(a.key, b.key) })

	return out
}

// desired makes the lanes of the places to look at now: one for each source, one for the flag set of the bootstrap
// file, and a lane with nothing to look at when there are none (a pass that says so is still a pass). The caller holds
// the lock.
func (s *Source) desired() []*lane {
	var want []*lane

	get := func(key string, scope flagsource.Scope, specs []SourceSpec, withDefault bool) {
		one, ok := s.lanes[key]
		if !ok {
			one = newLane(s, key, scope, specs)
			one.withDefault = withDefault
			s.lanes[key] = one
		}

		want = append(want, one)
	}

	for _, spec := range s.sources {
		get(laneKeyOf(spec), scopeOf(spec), []SourceSpec{spec}, false)
	}

	if s.def != nil {
		get(defaultLaneKey, flagsource.Scope{Connection: flagsource.BootstrapConnection}, nil, true)
	}

	if len(want) == 0 {
		get("", flagsource.Scope{}, nil, false)
	}

	return want
}

// doubled is the interval times the backoff factor, saturated: a huge interval must not wrap to a negative base.
func doubled(d time.Duration) time.Duration {
	if d > math.MaxInt64/backoffFactor {
		return math.MaxInt64
	}

	return d * backoffFactor
}

// backoffBase is the first wait of a failed pass: the doubled interval, at most the cap (a cap of zero is none).
func backoffBase(interval, limit time.Duration) time.Duration {
	if limit <= 0 {
		return doubled(interval)
	}

	return min(doubled(interval), limit)
}

// jitterValue is the draw of the random source for one wait, zero (every wait exact) without a source or with the
// jitter turned off.
func (s *Source) jitterValue() float64 {
	if s.cfg.Jitter == nil || s.cfg.DisableJitter {
		return 0
	}

	return jitter.Clamp(s.cfg.Jitter())
}

// laneKeyOf is the key of the lane of a source.
func laneKeyOf(spec SourceSpec) string { return scopeOf(spec).String() }

// scopeOf is the place a source looks at.
func scopeOf(spec SourceSpec) flagsource.Scope {
	return flagsource.Scope{Connection: spec.Connection, Prefix: spec.Prefix, Key: spec.Key}
}

// signature of the state a flag set file was sent in.
func signature(parts ...string) string { return strings.Join(parts, "\x00") }

// sortedRefs returns the refs in key order.
func sortedRefs(refs []flagsource.Ref) []flagsource.Ref {
	slices.SortFunc(refs, func(a, b flagsource.Ref) int { return strings.Compare(a.String(), b.String()) })

	return refs
}
