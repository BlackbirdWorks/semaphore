package segmentruntime

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"maps"
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// DefaultJoinTimeout bounds the wait of [RunVersions] for the passes at its end: a store call that ignores its
// context must not keep the relay from stopping.
const DefaultJoinTimeout = 5 * time.Second

// hungFactor is how many pull deadlines a pass may go without progress before it is hung. Every step of a pass (the
// pull of one set, the reads of the versions of one binding) tells its start (see pollEnv.alive) and is bound by one
// pull deadline, so the longest silence of a pass that only waits for its stores is one pull deadline.
const hungFactor = 2

// Poll configures [RunVersions].
type Poll struct {
	// Wait is the clock of the loop. Required.
	Wait Wait
	// Jitter returns a duration in [0, limit): the spread of the first poll of a binding. Nil means no spread.
	Jitter func(limit time.Duration) time.Duration
	// Logger (optional) receives one line for each change of the state of a connection (down, then works again), and one
	// for a set that fails while its store works. The failures of a store that is down are detail (debug). Nil discards.
	Logger *slog.Logger
	// OnError (optional) receives the failures of a poll. A holder that fails the same way as before is reported once.
	// It is called from the pass of a connection, so it may run beside another call.
	OnError func(error)
	// OnPass (optional) is called with true when the loop starts the pass of a connection and with false when the pass
	// ends: for a test or a metric, never on the request path.
	OnPass func(connection string, running bool)
	// OnIdle (optional) is called when the goroutine of a pass ended: after the connection is free to start another pass
	// and after the checks of its caches: for a test or a metric, never on the request path.
	OnIdle func(connection string)
	// OnConnection (optional) is called when the store of a connection starts failing (down) or works again, never
	// for each evaluation or poll. It is the only place that commits that state and runs on the loop, in order, from the
	// current bindings: like Logger it must return promptly.
	OnConnection func(connection string, down bool)
	// OnSnapshot (optional) is called after a refresh changed the member set that a snapshot segment holds (the first
	// pull, a new version, a segment that went missing). It runs in the pass of a connection and must return promptly: it
	// only tells a consumer to look again.
	OnSnapshot func()
	// Settling (optional) says whether the start check of a connection still retries it: the state lines of a
	// connection that goes down meanwhile (and the line of its return) stay quiet, as the check tells it once.
	Settling func(connection string) bool
	// Tick is the resolution of the loop: a binding is polled when its interval is due.
	Tick time.Duration
	// JoinTimeout bounds the wait for the passes when the loop ends. Zero means [DefaultJoinTimeout].
	JoinTimeout time.Duration
}

// passState is the pass of one connection: whether it runs, and since when (the time of the loop) its current operation
// started.
type passState struct {
	since   atomic.Int64
	running atomic.Bool
	warned  bool // only the loop touches it
}

// passRunner starts the passes of the loop and keeps what they share.
type passRunner struct {
	poll    *Poll
	running map[string]*passState // only the loop touches the map
	hung    map[string]bool       // only the loop touches hung and down: it is the one place that commits the state
	down    map[string]bool
	muted   map[string]bool // a connection whose down line was left out: its return is left out too
	passes  ctxwait.Group
	clock   atomic.Int64 // the time of the loop, for the passes
}

// BindingsStatus is the shared bindings of the dynamic segments that the views serve.
type BindingsStatus struct {
	// Connections is the state of the held sets of each connection, sorted by name.
	Connections []ConnectionSnapshots `json:"connections,omitempty"`
	// Lookups is the answer cache of each lookup segment and the breaker settings in force, sorted by connection and
	// name; one that flag sets share is listed once.
	Lookups []LookupCache `json:"lookups,omitempty"`
	// Breakers is the number of segments whose circuit breaker is open or half open, for each connection that has
	// lookup segments, sorted by name.
	Breakers []ConnectionBreakers `json:"breakers,omitempty"`
	// UnsupportedFormat counts segments with an unsupported metadata format for each connection that reads metadata,
	// sorted by name.
	UnsupportedFormat []ConnectionFormatCount `json:"unsupportedFormat,omitempty"`
	// Live is the number of bindings that the flag sets of the runtime use: one for each segments object, connection
	// and reading of a missing key, however many flag sets share it.
	Live int `json:"live"`
}

// ConnectionSnapshots counts the held sets (snapshot mode) of one connection by state, and their members.
type ConnectionSnapshots struct {
	// Connection is the name in the bootstrap file.
	Connection string `json:"connection"`
	// Loaded is the number of sets held and current.
	Loaded int `json:"loaded"`
	// Stale is the number of sets held after a refresh failed (or a set over the limit).
	Stale int `json:"stale"`
	// Missing is the number of segments that the store does not have.
	Missing int `json:"missing"`
	// NeverLoaded is the number of segments with no set yet.
	NeverLoaded int `json:"neverLoaded"`
	// Members is the number of members held, all the sets of the connection together.
	Members int `json:"members"`
}

// ConnectionBreakers counts the segments of a connection by the state of their breaker.
type ConnectionBreakers struct {
	// Connection is the name in the bootstrap file.
	Connection string `json:"connection"`
	// Open and HalfOpen count the segments in that state; the others are closed.
	Open     int `json:"open"`
	HalfOpen int `json:"halfOpen"`
}

// ConnectionFormatCount counts the segments of a connection whose metadata format is unsupported.
type ConnectionFormatCount struct {
	// Connection is the name in the bootstrap file.
	Connection string `json:"connection"`
	// Unsupported is the number of configured segments with an unsupported metadata format.
	Unsupported int `json:"unsupported"`
}

// RandomSpread returns a random duration in [0, limit), zero for a limit that is not positive: the production source of
// [Poll.Jitter].
func RandomSpread(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}

	n, err := rand.Int(rand.Reader, big.NewInt(int64(limit)))
	if err != nil {
		return 0
	}

	return time.Duration(n.Int64())
}

// RunVersions refreshes the dynamic segments of the views that views returns (the ones of the current runtime) every
// tick, off the request path, until ctx ends (or Wait fails): it reads the version keys of the lookup segments and
// refreshes the holders of the snapshot segments. Each distinct binding is polled once when its interval is due,
// however many flag sets use it. The bindings of one connection are polled in order in a pass of their own; the loop
// never waits for a pass, and a connection whose pass still runs is skipped, so a store that hangs delays no other
// connection and there is at most one pass for each connection. Each holder refresh has its own deadline
// ([DefaultPullTimeout]). A pass that runs for more than twice that deadline is hung (a store call that ignores its
// context): it is logged once, the connection counts as down, and the sets that nothing refreshes answer STALE after
// three intervals. The time of the loop is the sum of the ticks it waited, so it needs no wall clock and a test that
// drives Wait drives the polls. The loop is owned by the run context of the relay; the passes end with it, and it
// returns after them, or after [Poll.JoinTimeout] for a pass that does not end.
func RunVersions(ctx context.Context, views func() []*View, poll *Poll) {
	if poll.Logger != nil {
		// the lines of the loop carry component=segments, the word of the spans of its passes
		own := *poll
		own.Logger = logctx.Component(poll.Logger, tracing.ComponentSegments)
		poll = &own
		ctx = logctx.With(ctx, own.Logger)
	}

	run := &passRunner{
		poll: poll, running: map[string]*passState{}, hung: map[string]bool{}, down: map[string]bool{},
		muted: map[string]bool{},
	}
	known := map[*segBinding]struct{}{}
	now := time.Unix(0, 0)

	defer run.join(ctx)

	// a wait that fails (the context ended, or the wait of a test) ends the loop
	cfg := poller.Config{
		Interval: poll.Tick,
		Wait:     func(ctx context.Context, d time.Duration, _ <-chan struct{}) error { return poll.Wait(ctx, d) },
	}

	err := poller.Run(ctx, &cfg, func(ctx context.Context) error {
		now = now.Add(poll.Tick)
		run.clock.Store(now.UnixNano())

		bindings := liveBindings(views())
		due := map[string][]*segBinding{}
		byConn := map[string][]*segBinding{}
		live := make(map[*segBinding]struct{}, len(bindings))

		for _, b := range bindings {
			live[b] = struct{}{}
			byConn[b.connection] = append(byConn[b.connection], b)
			b.checkOverdue(now)

			if !run.busy(b.connection) && b.due(now, poll.Jitter) {
				due[b.connection] = append(due[b.connection], b)
			}
		}

		retire(known, live)

		known = live

		for _, name := range slices.Sorted(maps.Keys(due)) {
			run.start(ctx, name, joinShared(due[name], byConn[name], now), byConn[name], now)
		}

		for _, name := range slices.Sorted(maps.Keys(byConn)) {
			run.checkHung(ctx, name, byConn[name], now)
			run.report(ctx, name, byConn[name])
		}

		return nil
	})

	// The end of ctx or of the wait is the normal end of the loop. Any other error is a loop that did not run (a
	// negative tick is a bad option: the relay passes a constant, so this is for a caller that builds its own): it is
	// logged, with a logger or without one.
	if err != nil && (ctx.Err() == nil || poller.Refused(err)) {
		nilguard.LoggerOrDiscard(poll.Logger).LogAttrs(context.WithoutCancel(ctx), slog.LevelError,
			"the segment poll did not start", slogkit.Err(err))
	}
}

func (r *passRunner) busy(connection string) bool {
	state := r.running[connection]

	return state != nil && state.running.Load()
}

// join waits for the passes, for at most the join timeout: a pass that ignores its context is left behind, with one
// line.
func (r *passRunner) join(ctx context.Context) {
	// the wait is bounded by the join timeout, from now: ctx has ended (it is the end of the loop)
	waitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(r.poll.JoinTimeout, DefaultJoinTimeout))
	defer cancel()

	err := r.passes.Wait(waitCtx)
	if err != nil && r.poll.Logger != nil {
		r.poll.Logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelWarn,
			"a segment pass did not end with the relay: a store call ignores its context",
			slog.Int("passes", r.passes.Running()))
	}
}

// checkHung marks a connection whose pass runs for more than twice the deadline of a refresh, and logs it once.
func (r *passRunner) checkHung(ctx context.Context, connection string, bindings []*segBinding, now time.Time) {
	state := r.running[connection]
	hung := false

	if state != nil && state.running.Load() {
		var bound time.Duration
		for _, b := range bindings {
			bound = max(bound, b.pullTimeout)
		}

		hung = now.Sub(time.Unix(0, state.since.Load())) > hungFactor*bound
		if hung && !state.warned {
			state.warned = true

			if r.poll.Logger != nil {
				r.poll.Logger.LogAttrs(ctx, slog.LevelWarn,
					"a segment pass is hung: a store call does not return, its sets go stale",
					slog.String("connection", connection))
			}
		}
	} else if state != nil {
		state.warned = false
	}

	r.hung[connection] = hung
}

// start runs the pass of a connection: its due bindings in order, one after the other.
func (r *passRunner) start(
	ctx context.Context, connection string, list, all []*segBinding, now time.Time,
) {
	state := r.running[connection]
	if state == nil {
		state = &passState{}
		r.running[connection] = state
	}

	state.since.Store(now.UnixNano())
	state.warned = false // each pass reports a hang once
	state.running.Store(true)

	if r.poll.OnPass != nil {
		r.poll.OnPass(connection, true)
	}

	r.passes.Go(func() {
		// the pass is over when its refreshes are: the checks of the caches below run beside the next pass, so a cache
		// that does not answer cannot delay it. OnIdle comes after them, so the goroutine is over when it is told.
		release := sync.OnceFunc(func() {
			// the end is told before the connection is free to start another pass
			if r.poll.OnPass != nil {
				r.poll.OnPass(connection, false)
			}

			state.running.Store(false)
		})

		defer func() {
			release()

			if r.poll.OnIdle != nil {
				r.poll.OnIdle(connection)
			}
		}()

		errs := make([]error, 0, len(list))

		env := &pollEnv{
			now:      func() time.Time { return time.Unix(0, r.clock.Load()) },
			progress: func() { state.since.Store(r.clock.Load()) },
			changed:  r.poll.OnSnapshot,
			share:    newPassShare(),
		}

		for _, b := range list {
			// a panic of a store client is the failed pass of that binding: the other bindings are polled, the
			// connection is told free by the deferred call above, and the failure reaches OnError
			var found []error

			perr := panicguard.Call(ctx, "segment poll", func() { found = b.poll(ctx, now, env) })
			if perr != nil {
				found = append(found, perr)
			}

			errs = append(errs, found...)
		}

		r.reportErrors(ctx, all, errs)
		release()

		// the checks of the caches come after the refresh of every binding and after the connection is free: a cache
		// that does not answer holds back neither this pass nor the next one
		checkEnv := &pollEnv{now: env.now}
		errs = errs[:0]

		for _, b := range list {
			perr := panicguard.Call(ctx, "segment poll", func() { b.settle(ctx, now, checkEnv) })
			if perr != nil {
				errs = append(errs, perr)
			}
		}

		if len(errs) > 0 {
			r.reportErrors(ctx, all, errs)
		}
	})
}

// reportErrors passes the failures of a pass to OnError. The failure of a set that the store answered about (a key of
// the wrong type, a set over the limit) is a line of its own, once for the set and the class. The failure of a store
// that is down is detail: the connection writes its one line (see report).
func (r *passRunner) reportErrors(ctx context.Context, all []*segBinding, errs []error) {
	down := connectionDown(ctx, all)

	for _, reported := range errs {
		err := withoutPass(reported)

		if r.poll.Logger != nil {
			level := slog.LevelWarn
			attrs := []slog.Attr{slog.Any("error", err)}

			if failure, ok := errors.AsType[*holderError](err); ok {
				attrs = append(attrs, slog.String("segment", failure.name), slog.String("class", string(failure.class)))

				if down && failure.class != snapshot.ClassSet && failure.class != snapshot.ClassTooLarge {
					level = slog.LevelDebug
				}
			} else if down {
				level = slog.LevelDebug
			}

			r.poll.Logger.LogAttrs(logContext(ctx, reported), level, "a segment could not be refreshed", attrs...)
		}

		if r.poll.OnError != nil {
			r.poll.OnError(err)
		}
	}
}

// report logs and reports the connection when its state changed since the last call: down when its store fails or its
// pass is hung. Only the loop calls it, from the current bindings, so the state is committed in one place and in order;
// the result of a pass is seen at the next tick.
func (r *passRunner) report(ctx context.Context, name string, bindings []*segBinding) {
	down := r.hung[name] || connectionDown(ctx, bindings)

	if down == r.down[name] {
		return
	}

	r.down[name] = down

	quiet := r.muted[name]
	if down {
		quiet = r.poll.Settling != nil && r.poll.Settling(name)
	}

	r.muted[name] = down && quiet
	r.poll.reportConnection(ctx, quiet)(name, down)
}

// reportConnection logs the change of the state of a connection and passes it to OnConnection.
func (p *Poll) reportConnection(ctx context.Context, quiet bool) func(string, bool) {
	return func(name string, down bool) {
		if p.Logger != nil && !quiet {
			if down {
				p.Logger.LogAttrs(ctx, slog.LevelWarn, "a segment store fails: its segments are STORE_ERROR or STALE",
					slog.String("connection", name))
			} else {
				p.Logger.LogAttrs(ctx, slog.LevelInfo, "a segment store works again", slog.String("connection", name))
			}
		}

		if p.OnConnection != nil {
			p.OnConnection(name, down)
		}
	}
}

// Names returns the sorted, distinct names of the dynamic segments that the views serve.
func Names(views []*View) []string {
	seen := map[string]struct{}{}

	for _, view := range views {
		for _, group := range view.groups {
			for _, name := range slices.Concat(group.lookups, group.snapshots) {
				seen[name] = struct{}{}
			}
		}
	}

	return slices.Sorted(maps.Keys(seen))
}

// liveBindings returns the distinct bindings that the views use, in the order of the views.
func liveBindings(views []*View) []*segBinding {
	seen := map[*segBinding]struct{}{}

	var out []*segBinding

	for _, view := range views {
		for _, group := range view.groups {
			if _, dup := seen[group.bind]; !dup {
				seen[group.bind] = struct{}{}
				out = append(out, group.bind)
			}
		}
	}

	return out
}

// ConnectionNames returns the names of the connections that the views use, sorted. A connection that an earlier
// generation bound and these views do not use is not in it.
func ConnectionNames(views []*View) []string {
	names := map[string]struct{}{}

	for _, b := range liveBindings(views) {
		names[b.connection] = struct{}{}
	}

	return slices.Sorted(maps.Keys(names))
}

// breakerCounts counts the segments of each connection by the state of their breaker, sorted by connection.
func breakerCounts(bindings []*segBinding) []ConnectionBreakers {
	byConn := map[string]*ConnectionBreakers{}

	// bindings of two generations may share a resolver: it is counted once
	counted := map[*resolver.Resolver]struct{}{}

	for _, b := range bindings {
		if _, seen := counted[b.res]; seen || b.res == nil {
			continue
		}

		counted[b.res] = struct{}{}

		counts := byConn[b.connection]
		if counts == nil {
			counts = &ConnectionBreakers{Connection: b.connection}
			byConn[b.connection] = counts
		}

		segments := b.res.Status().Segments
		for name := range segments {
			switch segments[name].Breaker {
			case resolver.BreakerOpen:
				counts.Open++
			case resolver.BreakerHalfOpen:
				counts.HalfOpen++
			case resolver.BreakerClosed:
			}
		}
	}

	if len(byConn) == 0 {
		return nil
	}

	out := make([]ConnectionBreakers, 0, len(byConn))

	for _, name := range slices.Sorted(maps.Keys(byConn)) {
		out = append(out, *byConn[name])
	}

	return out
}

// formatCounts counts distinct configured segments with an unsupported metadata format for each connection that reads
// metadata, sorted by connection.
func formatCounts(bindings []*segBinding) []ConnectionFormatCount {
	byConn := map[string]map[string]struct{}{}

	for _, b := range bindings {
		if b.meta == nil {
			continue
		}

		seen := byConn[b.connection]
		if seen == nil {
			seen = map[string]struct{}{}
			byConn[b.connection] = seen
		}

		for _, name := range b.snapshots {
			if meta, ok := b.meta.MetaOf(name); ok && meta.FormatUnsupported {
				seen[name] = struct{}{}
			}
		}

		for _, name := range b.lookups {
			if meta, ok := b.meta.MetaOf(name); ok && meta.FormatUnsupported {
				seen[name] = struct{}{}
			}
		}
	}

	if len(byConn) == 0 {
		return nil
	}

	out := make([]ConnectionFormatCount, 0, len(byConn))

	for _, name := range slices.Sorted(maps.Keys(byConn)) {
		out = append(out, ConnectionFormatCount{Connection: name, Unsupported: len(byConn[name])})
	}

	return out
}

// Bindings reads the state of the bindings that the views use. It calls no store.
func Bindings(views []*View) BindingsStatus {
	bindings := liveBindings(views)
	out := BindingsStatus{Live: len(bindings)}
	byConn := map[string]*ConnectionSnapshots{}

	out.Lookups = lookupCaches(bindings)
	out.Breakers = breakerCounts(bindings)
	out.UnsupportedFormat = formatCounts(bindings)

	// bindings of two generations may share a holder (a flag set that keeps its flags beside one that follows the file):
	// one held set is counted once
	counted := map[*snapshot.Holder]struct{}{}

	for _, b := range bindings {
		if len(b.holders) == 0 {
			continue
		}

		conn := byConn[b.connection]
		if conn == nil {
			conn = &ConnectionSnapshots{Connection: b.connection}
			byConn[b.connection] = conn
		}

		for _, held := range b.holders {
			if _, seen := counted[held]; seen {
				continue
			}

			counted[held] = struct{}{}

			status := held.Status()
			conn.Members += status.Members

			switch {
			case status.LastError == snapshot.ClassMissing:
				conn.Missing++
			case !status.Loaded:
				conn.NeverLoaded++
			case status.LastError != snapshot.ClassNone || held.Stale():
				conn.Stale++
			default:
				conn.Loaded++
			}
		}
	}

	for _, name := range slices.Sorted(maps.Keys(byConn)) {
		out.Connections = append(out.Connections, *byConn[name])
	}

	return out
}

// RefreshVersions polls the bindings of the view that are due at now: one step of the loop for one view, off the
// request path. The error joins the failures; a segment whose version cannot be read keeps its version. It refreshes
// the holders and nothing more: it never calls the OnSnapshot hook of the poller, so a caller that needs the flag sets
// built again from the new members tells the engine itself (the poller does, for every pass it runs).
func (v *View) RefreshVersions(ctx context.Context, now time.Time) error {
	if v == nil {
		return nil
	}

	var errs []error

	for _, group := range v.groups {
		if group.bind.due(now, nil) {
			env := &pollEnv{now: func() time.Time { return now }}

			errs = append(errs, group.bind.poll(ctx, now, env)...)
			group.bind.settle(ctx, now, env)
		}
	}

	return errors.Join(errs...)
}

// retire marks the holders of the bindings that the runtime stopped using, unless a binding that it still uses took the
// holder over (a new generation of an object takes over the holders of its unchanged definitions).
func retire(known, live map[*segBinding]struct{}) {
	var kept map[*snapshot.Holder]struct{}

	for b := range known {
		if _, still := live[b]; still {
			continue
		}

		if kept == nil {
			kept = map[*snapshot.Holder]struct{}{}

			for current := range live {
				for _, holder := range current.holders {
					kept[holder] = struct{}{}
				}
			}
		}

		b.idle(kept)
	}
}
