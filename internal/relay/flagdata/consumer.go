package flagdata

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// Limits of the consumer.
const (
	// maxIgnoredShown is the number of ignored keys that the log names.
	maxIgnoredShown = 5
	// maxProblems is the number of problems that the status lists.
	maxProblems = 20
)

// The messages of the log about a flag set file that is not served as it is.
const (
	msgNotUsable     = "flag data: a flag set file is not usable"
	msgMoreNotUsable = "flag data: more flag set files are not usable than this log names; /info lists the first ones"
	msgFileRecovered = "flag data: a file of a flag set is not failing any more"
	msgSetValid      = "flag data: a flag set file that was reported is valid again"
	msgLostClaim     = "flag data: a flag set file lost a name, API key or public flag key to another file"
	msgPublicSet     = "flag data: flag set is served without an API key (public)"
	msgWithheld      = "flag data: the flag set is public now: content it read while it had API keys is not served " +
		"without a key, its files are read again"
)

// maxWaiting is the number of places that the status names while the relay waits for them.
const maxWaiting = 10

// ErrRunning is returned by a [Consumer.Run] while another one runs.
var ErrRunning = errors.New("flagdata: the consumer runs already")

// ErrGeneration is the cause of a pass that could not be turned into a generation: the previous generation stays.
var ErrGeneration = errors.New("flagdata: the generation cannot be built")

// Applier is the pipeline that builds and swaps the runtime: *flagruntime.Engine implements it. Submit does not block
// (the newest content wins).
type Applier interface {
	Submit(content *flagruntime.Content)
}

// Config configures a [Consumer].
type Config struct {
	Applier      Applier
	Logger       *slog.Logger
	Now          func() time.Time
	OnGeneration func(*Generation)
	// OnRetrySave is called at the end of a pass that did not emit a new generation, so the cache directory can
	// retry a save that failed earlier. It must not block.
	OnRetrySave func()
	// OnReady is called once, from the goroutine of the consumer, when the first pull is complete (the status says
	// Ready). It must not block.
	OnReady func(context.Context)
	// OnStartFailed is called once, from the goroutine of the consumer, when the start deadline passes while a source
	// has never been read (listed once without a failure): the relay is not ready, and the owner decides what to do (the
	// relay process stops with the error). Without it the consumer stays not ready and goes on reading. It must not block.
	OnStartFailed func(context.Context, error)
	// StartDeadline is the start deadline of the relay (bootstrap key startTimeout): the consumer waits for every source
	// to report once (listed, or failed) until then. It is the deadline of a context that [Consumer.Run] makes for the
	// wait and cancels when the first pull is complete. Zero is no bound (the relay never sets it: the bootstrap file has
	// a default and refuses zero).
	StartDeadline time.Time
	// Expected are the places that a first look has to list: what a relay that has not finished its first pull is waiting
	// for before the first look has ended.
	Expected []flagsource.Scope
	// MaxObjects and MaxTotalBytes are the ceiling of one generation, all the sources together.
	MaxObjects    int
	MaxTotalBytes int64
	// HeldTreeBytes is how many bytes of YAML and JSON flag files the trees that wait for the builder may stand for in one
	// pass; zero means 4 MiB, a negative number holds no tree. A tree is about 25 times the size of its text, and the
	// first pass validates every flag file before the builder starts, so the trees that the builder takes over, in place
	// of parsing the file again, are bounded (4 MiB of text is about 100 MB of trees): a file whose tree does not fit is
	// parsed again by the builder, with the same result. The builder lets a tree go as soon as it has read the file.
	HeldTreeBytes int
}

// unit is one flag set file as the consumer knows it.
type unit struct {
	err error
	// good is the last good content of each file that the flag set file names (see [goodKey]): what a file that fails
	// serves in its place. It holds the files of the last version that was built, and no other.
	good map[string]heldFile
	cur  *variant
	// claims are what the flag set file claims, known whenever its own bytes were read and decoded far enough, whatever
	// happens to the files it names; nil when they are not known.
	claims *setClaims
	ref    flagsource.Ref
	// label is the origin as a message shows it: bounded and with the control characters escaped.
	label  string
	origin string
	id     string
	// version is the version of the content of the last event: the marker of the flag set file and of every file it names.
	version string
	// content is the identity of the content of the last event, without modification times; empty when the source gave
	// no marker for the flag set file.
	content string
	// kind is the cause of err.
	kind ProblemKind
	// reason is the typed reason of the last unreadable event of the file.
	reason flagsource.Reason
	// pending is the content of each file of cur, by [goodKey]: it becomes good when a generation that serves cur is
	// built, never before, so a refused generation or a lost claim leaves the last served content as it was.
	pending map[string]heldFile
	// fileProblems are the files of the current version that are not served as they are.
	fileProblems []Problem
	// rank is the precedence of the source of the flag set file: a claim between files of two ranks goes to the lower.
	rank int
	// defRead tells that the last unreadable event came with the bytes of the flag set file itself: the definition was
	// read, and the problem is one of the files it names.
	defRead bool
	// ghost tells that no source has listed the flag set file yet, and a restored version of it is served until one
	// does: the place that holds it is not listed now.
	ghost bool
	// withheld tells that content read under API keys was refused to the flag set, which has none now, and that the
	// log has not said so yet.
	withheld bool
}

// Consumer holds the flag data. Its state belongs to the goroutine of [Consumer.Run].
type Consumer struct {
	created     time.Time
	applier     Applier
	checks      map[string]*checked
	passed      map[string]map[flagID]int
	trees       map[string]heldTree // the trees of the flag files that passed in this pass, for the builder
	loggedInval map[string]struct{}
	// settling is the invalid flag set file problems that one complete pass has seen and no log has told yet: it is
	// told when the next complete pass finds the same problem of the file (see [Consumer.noteInvalid]).
	settling map[string]struct{}
	// failingFiles is by the flag set file that holds them: the files of served flag sets that fall back to their last
	// good content.
	failingFiles   map[string]flagsource.Ref
	held           map[string]struct{} // the labels of the flag set files in a place that is not complete
	lastInvalid    []Problem
	units          map[flagsource.Ref]*unit
	lastPass       *flagsource.Event
	passCh         chan struct{}
	now            func() time.Time
	used           map[string]struct{}
	restored       map[string]struct{}
	log            *slog.Logger
	ready          chan struct{}
	claimed        map[string]claimHolder
	lastGood       map[string]*variant
	lastRes        *result
	lastIgnore     string
	dates          string
	sum            string
	lastLogged     string
	lastIncomplete string
	incomplete     []IncompleteSource
	waiting        []flagsource.Scope
	// neverRead are the expected places that no pass has listed without a failure yet: the first pull is complete when
	// none is left. A place is read by what is said of its own place (see [sameSource]): another source's failure
	// never keeps it here. A place that was read once never comes back: a later failure keeps the flag sets it served.
	neverRead []flagsource.Scope
	// unread are the never-read places that have reported a failure, with the cause: a failed listing, or a place whose
	// flag set files none could be read. A place that only waits for its first look is not in it.
	unread []IncompleteSource
	// cached are the connections whose flag sets the cache directory brought back.
	cached        map[string]struct{}
	moves         []claimMove
	downScopes    []flagsource.Scope
	cfg           Config
	stats         Status
	revision      uint64
	gen           uint64
	claimMoves    uint64
	treeBytes     int
	lastMore      int // the count of the files that the last summary record said were not named
	readyOnce     sync.Once
	mu            sync.Mutex
	running       atomic.Bool
	firstPullOpen bool
	unsaved       bool
	timedOut      bool
	timeoutLogged bool
	pulled        bool
	publicWarned  bool
}

// New returns a consumer. It starts nothing.
func New(cfg *Config) *Consumer {
	conf := *cfg
	conf.MaxObjects = cmp.Or(conf.MaxObjects, flagspec.DefaultMaxObjects)
	conf.MaxTotalBytes = cmp.Or(conf.MaxTotalBytes, flagspec.DefaultMaxTotalBytes)
	conf.HeldTreeBytes = cmp.Or(conf.HeldTreeBytes, defaultHeldTreeBytes)

	logger := conf.Logger
	logger = nilguard.LoggerOrDiscard(logger)

	nowFn := conf.Now
	if nowFn == nil {
		nowFn = clock.Now
	}

	cons := &Consumer{
		log:      logger,
		applier:  conf.Applier,
		now:      nowFn,
		cfg:      conf,
		units:    map[flagsource.Ref]*unit{},
		lastGood: map[string]*variant{},
		checks:   map[string]*checked{},
		trees:    map[string]heldTree{},
		passed:   map[string]map[flagID]int{},
		used:     map[string]struct{}{},
		ready:    make(chan struct{}),
		passCh:   make(chan struct{}),

		neverRead: slices.Clone(conf.Expected),
	}

	cons.stats.Waiting = waitingOf(incompleteOf(scopesAsIncomplete(conf.Expected)))

	return cons
}

// scopesAsIncomplete lists places that no look has listed yet.
func scopesAsIncomplete(scopes []flagsource.Scope) []flagsource.Incomplete {
	out := make([]flagsource.Incomplete, 0, len(scopes))

	for _, scope := range scopes {
		out = append(out, flagsource.Incomplete{Scope: scope})
	}

	return out
}

// firstOf is the first n of the list: the text of a start error and its log line stay short however many sources fail.
func firstOf(list []IncompleteSource, n int) []IncompleteSource {
	return list[:min(len(list), n)]
}

// waitingOf names the places that a start waits for, at most [maxWaiting].
func waitingOf(list []IncompleteSource) []string {
	if len(list) == 0 {
		return nil
	}

	out := make([]string, 0, min(len(list), maxWaiting+1))

	for i := range list {
		if i == maxWaiting {
			out = append(out, "and "+strconv.Itoa(len(list)-maxWaiting)+" more")

			break
		}

		out = append(out, list[i].Source)
	}

	return out
}

// Run reacts to the events until ctx is done or in is closed, and returns nil then. It is the one goroutine that
// touches the state: it starts none. A second Run while one runs returns [ErrRunning].
func (c *Consumer) Run(ctx context.Context, events <-chan flagsource.Event) error {
	if !c.running.CompareAndSwap(false, true) {
		return ErrRunning
	}

	defer c.running.Store(false)

	// the start wait is a context of this run only: it is cancelled with the first pull, and nothing holds it after that
	expired, endStart := c.startWait(ctx)
	defer endStart()

	for {
		select {
		case <-ctx.Done():
			return nil
		case event, open := <-events:
			if !open {
				return nil
			}

			c.guardedEvent(ctx, &event)

			if c.pulled && expired != nil {
				endStart()

				expired = nil
			}
		case <-expired:
			if ctx.Err() != nil {
				// the run ends: that is a stop, not a start timeout
				return nil
			}

			// what the source already sent may read the last place: it is handled before the start is given up
			if !c.settleBuffered(ctx, events) {
				return nil
			}

			c.expire(ctx)
			endStart()

			expired = nil
		}
	}
}

// Handle reacts to one event. It is what Run calls for each event; it must not be called while Run runs.
func (c *Consumer) Handle(ctx context.Context, event *flagsource.Event) { c.process(ctx, event) }

// Await waits until the consumer has handled the end of the given number of passes of its source, applied or not, and
// returns the error of ctx if that ends first. A caller that asked its source for a pass (a refresh) waits for the
// pass that it caused with it.
func (c *Consumer) Await(ctx context.Context, passes uint64) error {
	for {
		c.mu.Lock()
		seen, wake := c.stats.PassesSeen, c.passCh
		c.mu.Unlock()

		if seen >= passes {
			return nil
		}

		select {
		case <-wake:
		case <-ctx.Done():
			return fmt.Errorf("flagdata: await: %w", context.Cause(ctx))
		}
	}
}

// settleBuffered handles the events that wait in the channel when the start bound passes, the ones that were there when
// it began (the select of the run may take the bound before an event that is already ready). It takes only as many as
// the channel holds at that instant and never waits for more, so a stream of events cannot hold the bound back: after
// them the run decides once. It returns false when the channel is closed.
func (c *Consumer) settleBuffered(ctx context.Context, events <-chan flagsource.Event) bool {
	for range len(events) {
		event, open := <-events
		if !open {
			return false
		}

		c.guardedEvent(ctx, &event)

		if c.pulled || ctx.Err() != nil {
			break
		}
	}

	return true
}

// guardedEvent is [Consumer.onEvent] under a recover: the unit of work of the loop is one event. A panic drops that
// event and is logged; the generation that serves stays, and the loop takes the next event (the next change of the
// flag set brings its content again). The end of a pass is counted by a deferred call of the handler, so that the
// callers of [Consumer.Await] are released.
func (c *Consumer) guardedEvent(ctx context.Context, event *flagsource.Event) {
	panicguard.Run(ctx, "flag source event", func() { c.onEvent(ctx, event) })
}

// startWait returns the channel that the start deadline closes, and the function that releases it. A consumer with no
// deadline, or one that has pulled already, has none: the channel is nil and never closes.
func (c *Consumer) startWait(ctx context.Context) (<-chan struct{}, context.CancelFunc) {
	if c.cfg.StartDeadline.IsZero() || c.pulled {
		return nil, func() {}
	}

	startCtx, cancel := context.WithDeadline(ctx, c.cfg.StartDeadline)

	return startCtx.Done(), cancel
}

// onEvent handles one event of the run. It never ends the start wait: an event that comes at or after the deadline may
// have events behind it in the channel that complete the first pull, so only the timer branch of [Consumer.Run] (which
// takes what is buffered first) gives the start up.
func (c *Consumer) onEvent(ctx context.Context, event *flagsource.Event) { c.process(ctx, event) }

// readyAtBound ends the first pull at the start bound when no place is left that was never read (what is left waits for
// its live listing, and the flag sets it served from the cache directory stay served).
func (c *Consumer) readyAtBound(ctx context.Context) {
	c.pulled = true

	c.mu.Lock()
	c.stats.Ready = true
	c.stats.StartTimedOut = true
	c.mu.Unlock()

	if c.unsaved && c.lastRes != nil {
		c.persist(ctx, c.lastRes)
	}

	c.markReady(ctx)
	// the bound ends the first pull: what is still wrong in the places that were read is told now, once
	c.noteInvalid(ctx)
}

func (c *Consumer) process(ctx context.Context, event *flagsource.Event) {
	switch event.Kind {
	case flagsource.KindSet:
		c.onSet(event)
	case flagsource.KindUnreadable:
		c.onUnreadable(event)
	case flagsource.KindGone:
		c.onGone(event)
	case flagsource.KindPass:
		c.onPass(ctx, event)
	}
}

// touch returns the unit of a flag set file, and makes it when the file is new.
func (c *Consumer) touch(ref flagsource.Ref) *unit {
	if unt, ok := c.units[ref]; ok {
		return unt
	}

	origin := ref.String()
	unt := &unit{
		ref: ref, origin: origin, label: flagsource.Label(origin), id: setObjectName(origin),
	}
	unt.good = restoredGood(c.lastGood[unt.id])
	c.units[ref] = unt
	delete(c.restored, unt.id)

	return unt
}

// prunePassed drops what is kept of the flag files that no flag set serves any more, neither in its current version
// nor in its last good one: the memory of the checks goes with the files.
func (c *Consumer) prunePassed() {
	live := map[string]struct{}{}

	keep := func(vari *variant) {
		if vari == nil {
			return
		}

		for i := range vari.objs {
			obj := &vari.objs[i].obj
			live[passedKey(flagsource.FileKind(obj.Kind), flagsource.Ref{Connection: obj.Connection, Key: obj.Key})] = struct{}{}
		}
	}

	for _, unt := range c.units {
		keep(unt.cur)
	}

	for _, vari := range c.lastGood {
		keep(vari)
	}

	for where := range c.passed {
		if _, ok := live[where]; !ok {
			delete(c.passed, where)
		}
	}
}

func (c *Consumer) onSet(event *flagsource.Event) {
	unt := c.touch(event.Set)
	unt.rank = rankOf(event)

	version := versionOf(event)
	if unt.version == version && unt.cur != nil {
		// a repeat of the event that the unit is in already: events are idempotent by their version
		return
	}

	// the trees of what this version replaces are not needed: nothing is built from it
	superseded := unt.cur

	file, claims, err := claimsOf(event.Set, event.Bytes)
	unt.claims = claims

	if err != nil {
		unt.version = version
		unt.content = contentOf(event)
		unt.cur, unt.err, unt.kind = nil, err, kindOfErr(err)
		unt.fileProblems = nil

		c.dropSuperseded(superseded, nil)

		return
	}

	unt.pending, unt.withheld = nil, false

	unt.cur, unt.err = c.variantOf(unt, event, file, claims.name)
	unt.version = version
	unt.content = contentOf(event)

	if unt.err != nil {
		unt.fileProblems = nil
	}

	unt.kind = kindOfErr(unt.err)
	c.dropSuperseded(superseded, unt.cur)
}

func (c *Consumer) onUnreadable(event *flagsource.Event) {
	unt := c.touch(event.Set)
	unt.rank = rankOf(event)
	unt.version = versionOf(event)
	unt.content = contentOf(event)
	unt.cur = nil
	unt.fileProblems = nil

	switch {
	case len(event.Bytes) > 0:
		// the problem is one of the files the flag set file names: its own claims are known unless its keys fail checks
		_, claims, cerr := claimsOf(event.Set, event.Bytes)
		if cerr != nil && kindOfErr(cerr) == ProblemInvalidKeys {
			unt.claims = nil
			unt.err, unt.kind = cerr, ProblemInvalidKeys
			unt.reason, unt.defRead = event.Reason, false

			return
		}

		unt.claims = claims
	case !event.Reason.Transient():
		// the file is gone, refused, too large or empty: it claims nothing
		unt.claims = nil
	}
	// a problem that a retry may fix keeps the claims that were known: the file affects itself alone

	unt.err, unt.kind = flagsource.Problemf("%s", event.Detail), kindOfReason(event.Reason)
	unt.reason, unt.defRead = event.Reason, len(event.Bytes) > 0
}

// kindOfErr is the kind of the problem of a version that was read: none when it has no error.
func kindOfErr(err error) ProblemKind {
	if err == nil {
		return ""
	}

	if typed, ok := errors.AsType[*typedProblemError](err); ok {
		return typed.kind
	}

	return ProblemInvalid
}

// rankOf is the precedence of the source of an event: the flag set of the bootstrap file comes first (0), whatever the
// event says, and every flag set file after it (1 and more).
func rankOf(event *flagsource.Event) int {
	if event.Set == flagsource.BootstrapRef() {
		return 0
	}

	return max(event.Rank, 1)
}

func (c *Consumer) onGone(event *flagsource.Event) {
	delete(c.units, event.Set)
}

// onPass settles the claims of the units as they are at the end of a full pass, and hands a new generation to the
// applier when the content changed.
func (c *Consumer) onPass(ctx context.Context, event *flagsource.Event) {
	defer c.endPass()

	// the trees that the builder did not take with this pass are not kept for the next one
	defer c.dropTrees()

	c.decide(ctx, event, true)
}

// decide settles the claims of the end of a pass and applies them: every flag set is served as soon as its own source
// has loaded, whatever the other sources did. The first pull is complete when no place is waiting for its first look.
// looked is false when no pass has ended and the start bound stands in for one: nothing was listed, so no flag set file
// and no restored flag set is taken as gone.
func (c *Consumer) decide(ctx context.Context, event *flagsource.Event, looked bool) {
	kept := *event
	c.lastPass = &kept
	c.firstPullOpen = !c.pulled

	if looked {
		c.dropGone(event)
	}

	c.incomplete = incompleteOf(event.Incomplete)
	c.waiting = event.Waiting

	c.downScopes = c.downScopes[:0]
	for _, inc := range event.Incomplete {
		c.downScopes = append(c.downScopes, inc.Scope)
	}

	c.neverRead = slices.DeleteFunc(c.neverRead, func(place flagsource.Scope) bool {
		if _, ok := c.cached[place.Connection]; ok {
			return true
		}

		if c.refused(place) {
			// the place lists, and no flag set file of it could be read (access to the objects is denied): nothing was read
			return false
		}

		return !slices.ContainsFunc(event.Incomplete, func(inc flagsource.Incomplete) bool {
			return sameSource(place, inc.Scope)
		})
	})

	c.unread = c.unreadOf(event)

	var endedByBound bool

	if len(c.waiting) == 0 && len(c.neverRead) == 0 {
		// the read that the deadline cut can end its pass before the timer of the bound: the bound ended the wait all the
		// same, so the status says so whichever of the two came first. A run that was stopped records no start timeout.
		if ctx.Err() == nil && c.boundIsOver() {
			c.timedOut, endedByBound = true, true
		}

		c.pulled = true
	}

	c.holdIncomplete()

	now := c.now()
	res, invalid, err := c.choose(append(c.sortedUnits(), c.ghosts(looked)...))

	// the files that this pass validated are the ones to remember
	for key := range c.checks {
		if _, ok := c.used[key]; !ok {
			delete(c.checks, key)
		}
	}

	c.prunePassed()

	c.used = map[string]struct{}{}

	if err != nil {
		c.failed(ctx, err)

		// a pass that is refused as a whole records no status of its own: the bound that ended the wait with it is
		// recorded here, as its timer would have done had it come first
		if endedByBound {
			c.readyAtBound(ctx)
		}

		return
	}

	c.noteWithheld(ctx)
	c.noteMoves(ctx)
	c.noteIgnored(ctx, event)
	c.noteIncomplete(ctx)
	c.noteTimeout(ctx)

	c.apply(ctx, res, invalid, now)
}

// noteWithheld warns, once, of each flag set that lost its API keys and whose earlier content is not served for it.
func (c *Consumer) noteWithheld(ctx context.Context) {
	for _, unt := range c.sortedUnits() {
		if !unt.withheld || unt.claims == nil {
			continue
		}

		unt.withheld = false

		c.log.LogAttrs(ctx, slog.LevelWarn, msgWithheld,
			slog.String("file", unt.label), slog.String("flagSet", unt.claims.name))
	}
}

// markReady ends the wait of [Consumer.Ready] and, the first time, tells the owner of the consumer that the first pull
// is complete.
func (c *Consumer) markReady(ctx context.Context) {
	c.readyOnce.Do(func() {
		close(c.ready)

		if c.cfg.OnReady != nil {
			c.cfg.OnReady(ctx)
		}
	})
}

// holdIncomplete notes the flag set files that lie in a place that the pass did not complete: the first look of the
// place is not over, or it could not be listed. What is wrong with them is judged when the place is complete.
func (c *Consumer) holdIncomplete() {
	c.held = map[string]struct{}{}

	for ref, unt := range c.units {
		inPlace := func(scope flagsource.Scope) bool { return scope.Contains(ref) }
		if slices.ContainsFunc(c.downScopes, inPlace) || slices.ContainsFunc(c.waiting, inPlace) {
			c.held[unt.label] = struct{}{}
		}
	}
}

// ghosts are the flag sets of a restored state that no source has confirmed yet, while the place that may hold them
// cannot be listed: the version that was restored stays as it is (it holds its claims after every file that is readable
// now). The cache record holds the connection of the flag set file, so a restored flag set belongs to that place. A
// record of an older run does not: its flag set belongs to the places of the connections of its flag files (to every
// place when it has none). Once such a place is listed and the file is not in it, the restored flag set is gone,
// whatever other place is down; while it cannot be listed, "cannot read" is not "removed". Only restored flag sets are
// ghosts: a file that this process served and that a place reports gone is gone at once.
// While no pass has ended (looked is false) no place has said anything, and every restored flag set stays.
func (c *Consumer) ghosts(looked bool) []*unit {
	var out []*unit

	for id := range c.restored {
		vari := c.lastGood[id]
		if vari == nil || (looked && !c.placeIsDown(vari)) {
			delete(c.restored, id)

			continue
		}

		out = append(
			out,
			&unit{id: id, origin: "restored/" + id, label: "restored/" + id, rank: math.MaxInt32, ghost: true},
		)
	}

	return out
}

// placeIsDown tells whether a place that may hold the flag set of a restored version cannot be listed now.
func (c *Consumer) placeIsDown(vari *variant) bool {
	if len(c.downScopes) == 0 {
		return false
	}

	conns := map[string]struct{}{}

	for i := range vari.objs {
		obj := &vari.objs[i].obj

		switch {
		case obj.Kind == flagspec.KindFlagSets && obj.Connection != VirtualConnection:
			// the place of the flag set file itself: the only one that can say it is gone
			return c.connIsDown(map[string]struct{}{obj.Connection: {}})
		case obj.Connection != VirtualConnection:
			conns[obj.Connection] = struct{}{}
		}
	}

	if len(conns) == 0 {
		return true
	}

	return c.connIsDown(conns)
}

// connIsDown tells whether a place of one of the connections cannot be listed now.
func (c *Consumer) connIsDown(conns map[string]struct{}) bool {
	return slices.ContainsFunc(c.downScopes, func(scope flagsource.Scope) bool {
		_, ok := conns[scope.Connection]

		return ok
	})
}

// dropGone forgets what the end of a pass shows to be gone.
func (c *Consumer) dropGone(event *flagsource.Event) {
	c.prune(event)

	if len(event.Incomplete) == 0 {
		// every place is listed: a restored flag set that no source has is gone
		c.restored = nil
	}
}

// prune forgets the flag set files that the pass did not find in the places it listed. The ones in a place that it
// could not list stay as they are.
func (c *Consumer) prune(event *flagsource.Event) {
	present := make(map[flagsource.Ref]struct{}, len(event.Present))
	for _, ref := range event.Present {
		present[ref] = struct{}{}
	}

	for ref := range c.units {
		if _, ok := present[ref]; !ok && !slices.ContainsFunc(event.Incomplete, func(inc flagsource.Incomplete) bool {
			return inc.Scope.Contains(ref)
		}) {
			delete(c.units, ref)
		}
	}
}

// sameSource tells whether a place of a pass (a failure or a first look that has not ended) is the place of the
// expected source itself. A source is read, or not, by what is said of its own place: the failure of another source
// whose place overlaps it (a prefix below it, a prefix above it) is that source's failure, and never undoes a read. A
// prefix is compared with its closing slash, as the sources write it.
func sameSource(place, scope flagsource.Scope) bool {
	return place.Connection == scope.Connection && place.Key == scope.Key &&
		slashed(place.Prefix) == slashed(scope.Prefix)
}

// slashed is a prefix as a directory: it ends with a slash, and the whole connection stays empty.
func slashed(prefix string) string {
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		return prefix + "/"
	}

	return prefix
}

// noteTimeout logs, once, that the start bound is over, with every place that has never been read and its cause (the
// read that the bound cut, when nothing else is known). It is the one line of the bound: the stop of the relay does not
// repeat it.
func (c *Consumer) noteTimeout(ctx context.Context) {
	if !c.timedOut || len(c.neverRead) == 0 || c.timeoutLogged {
		return
	}

	c.timeoutLogged = true

	c.log.LogAttrs(
		ctx,
		slog.LevelError,
		"flag data: the start timeout is over and a flag source was never read: the relay is not ready",
		slog.Any("sources", waitingOf(incompleteOf(scopesAsIncomplete(c.neverRead)))),
		slog.Any("causes", firstOf(c.startCauses(), maxWaiting)),
	)
}

// boundIsOver tells that the start deadline has passed and the bound has not been handled yet: the first read of a
// source is cut at that very instant, so its pass can reach the consumer just before the timer of the bound does, and
// [Consumer.noteTimeout] is the line that tells the unread sources then. It reads the wall clock, like the timer of
// [Consumer.Run] that the same deadline arms.
func (c *Consumer) boundIsOver() bool {
	//nolint:forbidigo // compares against runtime-clock StartDeadline timer
	return !c.timedOut && !c.pulled && !c.cfg.StartDeadline.IsZero() && !time.Now().Before(c.cfg.StartDeadline)
}

// incompleteOf is the status of the places that a pass could not list.
func incompleteOf(list []flagsource.Incomplete) []IncompleteSource {
	out := make([]IncompleteSource, 0, len(list))

	for _, inc := range list {
		out = append(out, IncompleteSource{Source: inc.Scope.String(), Reason: string(inc.Reason), Detail: inc.Detail})
	}

	return out
}

// endPass counts the pass and wakes the callers of [Consumer.Await].
func (c *Consumer) endPass() {
	c.mu.Lock()
	c.stats.PassesSeen++
	close(c.passCh)
	c.passCh = make(chan struct{})
	c.mu.Unlock()
}

func (c *Consumer) sortedUnits() []*unit {
	out := make([]*unit, 0, len(c.units))
	for _, unt := range c.units {
		out = append(out, unt)
	}

	slices.SortFunc(out, func(a, b *unit) int { return strings.Compare(a.origin, b.origin) })

	return out
}

// noteIgnored logs the keys that are not flag set files, once per distinct set.
func (c *Consumer) noteIgnored(ctx context.Context, event *flagsource.Event) {
	sig := fmt.Sprint(event.IgnoredCount, ":", strings.Join(event.Ignored, ","))
	if sig == c.lastIgnore {
		return
	}

	c.lastIgnore = sig

	if event.IgnoredCount > 0 {
		c.log.LogAttrs(
			ctx,
			slog.LevelInfo,
			"flag data: objects that are not flag set files are ignored",
			slog.Int(
				"count",
				event.IgnoredCount,
			),
			slog.Any("first", event.Ignored[:min(len(event.Ignored), maxIgnoredShown)]),
		)
	}
}

// servingOf says what the relay does with the flag set while its file is not usable.
func servingOf(prob *Problem) string {
	if prob.child {
		if prob.KeptPrevious {
			return "the file keeps serving its last good content, the other files of the flag set are served"
		}

		return "the file is not served until it is fixed, the other files of the flag set are served"
	}

	if prob.KeptPrevious {
		return "the flag set keeps serving its last good version"
	}

	return "the flag set is not served until the file is fixed"
}

// isHeld says whether a file, or the flag set file that owns it, is in a place that is not complete.
func (c *Consumer) isHeld(file string) bool {
	if _, held := c.held[file]; held {
		return true
	}

	for label := range c.held {
		if ownedBy(file, label) {
			return true
		}
	}

	return false
}

// ownedBy says whether a problem file is the flag set file with that label or one of the files it names (their label
// is the label of the set, then " / ", then the file).
func ownedBy(file, label string) bool {
	return file == label || strings.HasPrefix(file, label+" / ")
}

// failed records a pass that could not be turned into a generation. The previous generation stays.
func (c *Consumer) failed(ctx context.Context, err error) {
	msg := err.Error()

	c.mu.Lock()
	c.stats.Failures++
	c.stats.LastError, c.stats.LastErrorAt = msg, c.now()
	first := msg != c.lastLogged
	c.lastLogged = msg
	gen := c.gen
	c.mu.Unlock()

	if first {
		c.log.LogAttrs(ctx, slog.LevelWarn, "flag data: the pass cannot be applied, the previous generation stays",
			slog.Uint64("generation", gen), slog.String("error", msg))
	}

	c.retrySave(ctx)
}
