package flagdata

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Limits of the consumer.
const (
	// versionsPerFile is the number of versions of a flag set file that a generation may serve: the current and the last
	// good.
	versionsPerFile = 2
	// maxIgnoredShown is the number of ignored keys that the log names.
	maxIgnoredShown = 5
	// maxProblems is the number of problems that the status lists.
	maxProblems = 20
	// maxHeld is the number of released names and API keys the consumer holds for their owners at one time.
	maxHeld = 5000
	// contestLogEvery is the time between two log lines about one contested claim.
	contestLogEvery = 5 * time.Minute
)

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
	// Expected are the places that a first look has to list: what a relay that is not ready yet is waiting for before the
	// first look has ended.
	Expected   []flagsource.Scope
	ClaimGrace time.Duration
	// MaxObjects and MaxTotalBytes are the ceiling of one generation, all the sources together.
	MaxObjects    int
	MaxTotalBytes int64
	// StartTimeout is how long a start with no state waits for every source to be listed once; zero waits for ever.
	StartTimeout time.Duration
}

// unit is one flag set file as the consumer knows it.
type unit struct {
	err error
	cur *variant
	// claims are what the flag set file claims, known whenever its own bytes were read and decoded far enough, whatever
	// happens to the files it names; nil when they are not known.
	claims *setClaims
	ref    flagsource.Ref
	origin string
	// label is the origin as a message shows it: bounded and with the control characters escaped.
	label string
	id    string
	// version is the version of the content of the last event: the marker of the flag set file and of every file it names.
	version string
	// firstPass is the number of the pass in which the flag set file was first seen.
	firstPass uint64
	// rank is the precedence of the source of the flag set file: a claim between files of two ranks goes to the lower.
	rank int
}

// Consumer holds the flag data. Its state belongs to the goroutine of [Consumer.Run].
type Consumer struct {
	created        time.Time
	started        time.Time
	lastPass       *flagsource.Event
	applier        Applier
	log            *slog.Logger
	pubOwner       map[string]holder
	contests       map[string]Contest
	contestLog     map[string]time.Time
	contested      []Contest
	incomplete     []IncompleteSource
	units          map[flagsource.Ref]*unit
	lastGood       map[string]*variant
	owner          map[string]holder
	keyOwner       map[string]holder
	passCh         chan struct{}
	now            func() time.Time
	used           map[string]struct{}
	ids            map[string]struct{}
	checks         map[string]*checked
	ready          chan struct{}
	lastIgnore     string
	lastLogged     string
	lastIncomplete string
	sum            string
	dates          string
	lastInval      string
	cfg            Config
	stats          Status
	pass           uint64
	gen            uint64
	revision       uint64
	timedOut       bool
	timeoutLogged  bool
	readyOnce      sync.Once
	mu             sync.Mutex
	running        atomic.Bool
}

// New returns a consumer. It starts nothing.
func New(cfg *Config) *Consumer {
	conf := *cfg
	conf.MaxObjects = cmp.Or(conf.MaxObjects, controlplane.DefaultMaxObjects)
	conf.MaxTotalBytes = cmp.Or(conf.MaxTotalBytes, controlplane.DefaultMaxTotalBytes)

	logger := conf.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	nowFn := conf.Now
	if nowFn == nil {
		nowFn = clock.Now
	}

	cons := &Consumer{
		log:        logger,
		applier:    conf.Applier,
		now:        nowFn,
		cfg:        conf,
		pass:       1,
		units:      map[flagsource.Ref]*unit{},
		lastGood:   map[string]*variant{},
		owner:      map[string]holder{},
		keyOwner:   map[string]holder{},
		pubOwner:   map[string]holder{},
		contestLog: map[string]time.Time{},
		checks:     map[string]*checked{},
		used:       map[string]struct{}{},
		ready:      make(chan struct{}),
		passCh:     make(chan struct{}),
		started:    nowFn(),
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

// maxWaiting is the number of places that the status names while the relay waits for them.
const maxWaiting = 10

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

	for {
		expired, stop := c.startTimer()

		select {
		case <-ctx.Done():
			stop()

			return nil
		case event, open := <-events:
			stop()

			if !open {
				return nil
			}

			c.process(ctx, &event)
		case <-expired:
			c.expire(ctx)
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

// startTimer is the timer of the start timeout: it runs while a start with no state waits for its sources, and only
// when a timeout is set. The stop function releases it.
func (c *Consumer) startTimer() (<-chan time.Time, func()) {
	if c.cfg.StartTimeout <= 0 || c.gen > 0 || c.timedOut {
		return nil, func() {}
	}

	timer := time.NewTimer(max(c.cfg.StartTimeout-c.now().Sub(c.started), 0))

	return timer.C, func() { timer.Stop() }
}

// expire ends the wait of a start whose time is over: the relay goes on with the places that were listed.
func (c *Consumer) expire(ctx context.Context) {
	last := c.lastPass
	if last == nil {
		// no look ended at all: nothing was listed, and every place is waited for
		last = &flagsource.Event{Kind: flagsource.KindPass, Incomplete: scopesAsIncomplete(c.cfg.Expected)}
	}

	c.decide(ctx, last, true)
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
		ref: ref, origin: origin, label: flagsource.Label(origin), id: setObjectName(origin), firstPass: c.pass,
	}
	c.units[ref] = unt

	return unt
}

func (c *Consumer) onSet(event *flagsource.Event) {
	unt := c.touch(event.Set)
	unt.rank = rankOf(event)

	version := versionOf(event)
	if unt.version == version && unt.cur != nil {
		// a repeat of the event that the unit is in already: events are idempotent by their version
		return
	}

	unt.version = version

	file, claims, err := claimsOf(event.Set, event.Bytes)
	unt.claims = claims

	if err != nil {
		unt.cur, unt.err = nil, err

		return
	}

	unt.cur, unt.err = c.variantOf(event, file, claims.name)
}

func (c *Consumer) onUnreadable(event *flagsource.Event) {
	unt := c.touch(event.Set)
	unt.rank = rankOf(event)
	unt.version = versionOf(event)
	unt.cur = nil

	switch {
	case len(event.Bytes) > 0:
		// the problem is one of the files the flag set file names: its own claims are known
		_, unt.claims, _ = claimsOf(event.Set, event.Bytes)
	case !event.Reason.Transient():
		// the file is gone, refused, too large or empty: it claims nothing
		unt.claims = nil
	}
	// a problem that a retry may fix keeps the claims that were known: the file affects itself alone

	unt.err = flagsource.Problemf("%s", event.Detail)
}

// rankOf is the precedence of the source of an event: the flag set of the bootstrap file comes first, whatever the event
// says.
func rankOf(event *flagsource.Event) int {
	if event.Set == flagsource.BootstrapRef() {
		return 0
	}

	return event.Rank
}

func (c *Consumer) onGone(event *flagsource.Event) {
	delete(c.units, event.Set)
}

// onPass settles the claims of the units as they are at the end of a full pass, and hands a new generation to the
// applier when the content changed.
func (c *Consumer) onPass(ctx context.Context, event *flagsource.Event) {
	defer c.endPass()

	c.decide(ctx, event, false)
}

// decide settles the claims of the end of a pass. A start with no state that waits for sources goes on when the time
// of the start timeout is over (or when expire says so).
func (c *Consumer) decide(ctx context.Context, event *flagsource.Event, expired bool) {
	if c.gen == 0 {
		kept := *event
		c.lastPass = &kept
	}

	c.prune(event)

	c.incomplete = incompleteOf(event.Incomplete)

	if len(c.incomplete) > 0 && c.gen == 0 && c.holdStart(ctx, expired) {
		c.pass++

		return
	}

	c.ids = make(map[string]struct{}, len(c.units))
	for _, unt := range c.units {
		c.ids[unt.id] = struct{}{}
	}

	now := c.now()
	res, invalid, err := c.choose(c.sortedUnits(), now)
	c.noteContested(ctx, now)

	// the files that this pass validated are the ones to remember
	for key := range c.checks {
		if _, ok := c.used[key]; !ok {
			delete(c.checks, key)
		}
	}

	c.used = map[string]struct{}{}

	if err != nil {
		c.failed(ctx, err)
		c.pass++

		return
	}

	c.noteIgnored(ctx, event)
	c.noteTimeout(ctx)

	c.apply(ctx, res, invalid, now)
	c.pass++
}

// startTimeoutOver tells that the start timeout is set and has passed.
func (c *Consumer) startTimeoutOver() bool {
	return c.cfg.StartTimeout > 0 && c.now().Sub(c.started) >= c.cfg.StartTimeout
}

// prune forgets the flag set files that the pass did not find in the places it listed. The ones in a place that it could
// not list stay as they are.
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

// holdStart tells that a start with no state goes on waiting for its sources. A start with no restored state is ready only
// after a pass in which every source was listed: a relay must not answer 401 for a team whose source was down at the
// start. When the start timeout is over the sources that were listed are served instead; the flag sets of the others are
// not known, so their API keys answer as unknown keys until those sources are listed.
func (c *Consumer) holdStart(ctx context.Context, expired bool) bool {
	if !expired && !c.startTimeoutOver() {
		c.waiting(ctx, nil)

		return true
	}

	c.timedOut = true

	return false
}

// waiting records a pass of a start that has no state to serve yet: nothing is applied and the relay is not ready.
func (c *Consumer) waiting(ctx context.Context, invalid []Problem) {
	c.mu.Lock()
	c.stats.Passes++
	c.stats.Invalid = invalid
	c.stats.Contested = c.contested
	c.stats.Incomplete = c.incomplete
	c.stats.Waiting = waitingOf(c.incomplete)
	c.stats.LastApplied = time.Time{}
	c.mu.Unlock()

	c.noteInvalid(ctx, invalid)
	c.noteIncomplete(ctx)
}

// noteTimeout logs, once, that the start timeout ended the wait and which sources were not listed.
func (c *Consumer) noteTimeout(ctx context.Context) {
	if !c.timedOut || len(c.incomplete) == 0 || c.timeoutLogged {
		return
	}

	c.timeoutLogged = true

	c.log.LogAttrs(
		ctx,
		slog.LevelWarn,
		"flag data: the start timeout is over: the relay is ready without the sources that were not listed; their API keys "+
			"answer as unknown keys until they are",
		slog.Any("sources", waitingOf(c.incomplete)),
		slog.Duration("startTimeout", c.cfg.StartTimeout),
	)
}

// noteIncomplete logs the places that could not be listed, once until the set changes.
func (c *Consumer) noteIncomplete(ctx context.Context) {
	var sig strings.Builder

	for _, inc := range c.incomplete {
		sig.WriteString(inc.Source + ":" + inc.Reason + ";")
	}

	if sig.String() == c.lastIncomplete {
		return
	}

	c.lastIncomplete = sig.String()

	for _, inc := range c.incomplete {
		c.log.LogAttrs(ctx, slog.LevelWarn, "flag data: a source could not be listed, its flag sets stay as they are",
			slog.String("source", inc.Source), slog.String("reason", inc.Reason), slog.String("detail", inc.Detail))
	}
}

// incompleteOf is the status of the places that a pass could not list.
func incompleteOf(list []flagsource.Incomplete) []IncompleteSource {
	out := make([]IncompleteSource, 0, len(list))

	for _, inc := range list {
		out = append(out, IncompleteSource{Source: inc.Scope.String(), Reason: string(inc.Reason), Detail: inc.Detail})
	}

	return out
}

// noteContested keeps the claims that several files make and nobody held, and logs each at ERROR: once, and again
// every [contestLogEvery] while it lasts. No API key is in a message: a label holds its hash.
func (c *Consumer) noteContested(ctx context.Context, now time.Time) {
	c.contested = c.contested[:0:0]

	for key, contest := range c.contests {
		c.contested = append(c.contested, contest)

		last, logged := c.contestLog[key]
		if logged && now.Sub(last) < contestLogEvery {
			continue
		}

		c.contestLog[key] = now

		c.log.LogAttrs(
			ctx,
			slog.LevelError,
			"flag data: several flag set files of one source claim one name or API key that none served before; none is served for it",
			slog.String("claim", contest.Claim),
			slog.Any("files", contest.Files),
		)
	}

	slices.SortFunc(c.contested, func(a, b Contest) int {
		return cmp.Or(strings.Compare(a.Claim, b.Claim), slices.Compare(a.Files, b.Files))
	})

	for key := range c.contestLog {
		if _, still := c.contests[key]; !still {
			delete(c.contestLog, key)
		}
	}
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

// apply hands the result of a pass to the applier when its content is new, and records the status.
func (c *Consumer) apply(ctx context.Context, res *result, invalid []Problem, now time.Time) {
	changed := res.sum != c.sum
	if changed {
		c.gen++
		c.sum = res.sum
		c.revision++
		c.created = now
	}

	// the same flag data with other dates (a file written again with the same bytes): the same generation, the dates of
	// the flag sets move, and no change is announced
	redated := !changed && res.dates != c.dates
	if redated {
		c.revision++
	}

	c.dates = res.dates

	recovered := c.lastLogged != ""
	c.lastLogged = ""

	c.mu.Lock()
	c.stats = Status{
		Passes:          c.stats.Passes + 1,
		Failures:        c.stats.Failures,
		Generation:      c.gen,
		ContentChecksum: res.sum,
		Objects:         res.objects,
		ObjectCount:     len(res.objects),
		Revision:        c.revision,
		FlagSets:        res.flagSets,
		Flags:           res.flags,
		LastApplied:     now,
		Invalid:         invalid,
		Contested:       c.contested,
		Incomplete:      c.incomplete,
		StartTimedOut:   c.timedOut && len(c.incomplete) > 0,
		Ready:           true,
		PassesSeen:      c.stats.PassesSeen,
	}
	c.mu.Unlock()

	switch {
	case changed:
		c.publish(res)
	case redated:
		c.submit(res)
	}

	c.readyOnce.Do(func() { close(c.ready) })
	c.noteInvalid(ctx, invalid)

	if recovered {
		c.log.LogAttrs(ctx, slog.LevelInfo, "flag data recovered",
			slog.Uint64("generation", c.gen), slog.String("contentChecksum", res.sum))
	}
}

func (c *Consumer) noteInvalid(ctx context.Context, invalid []Problem) {
	var inval strings.Builder

	for _, p := range invalid {
		inval.WriteString(p.File + ": " + p.Reason + "; ")
	}

	if inval.String() == c.lastInval {
		return
	}

	c.lastInval = inval.String()

	for _, p := range invalid {
		c.log.LogAttrs(ctx, slog.LevelWarn, "flag data: a flag set file is not usable",
			slog.String("file", p.File), slog.String("reason", p.Reason), slog.Bool("keptPrevious", p.KeptPrevious))
	}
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
}

// submit hands the content to the applier.
func (c *Consumer) submit(res *result) {
	if c.applier != nil {
		c.applier.Submit(&flagruntime.Content{
			Objects: res.content(), Generation: c.gen, Revision: c.revision,
		})
	}
}

// publish hands the new content to the applier and to the cache directory.
func (c *Consumer) publish(res *result) {
	c.submit(res)

	if c.cfg.OnGeneration == nil {
		return
	}

	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: Channel,
		Generation: c.gen, Objects: res.objects,
	}

	if !c.created.IsZero() {
		created := c.created
		manifest.CreatedAt = &created
	}

	encoded, err := controlplane.MarshalManifest(manifest)
	if err != nil {
		return
	}

	objects := make(map[string]GenerationObject, len(res.objects))
	for i := range res.objects {
		obj := &res.objects[i]
		objects[obj.Name] = GenerationObject{
			Kind: obj.Kind, Format: obj.Format, Checksum: obj.Checksum, Bytes: res.bodies[obj.Name],
		}
	}

	c.cfg.OnGeneration(&Generation{
		ETag: `"` + res.sum + `"`, Manifest: encoded, Objects: objects, Number: c.gen, Revision: c.revision,
	})
}

// versionOf is what tells two events of one flag set file apart: its marker, and the marker and size of every file that
// it names. Equal versions are equal content.
func versionOf(event *flagsource.Event) string {
	var out strings.Builder

	out.WriteString(event.Marker + "\x00" + strconv.Itoa(rankOf(event)) + "\x00" + stamp(event.Modified))

	for i := range event.Files {
		out.WriteString(
			"\x00" + event.Files[i].Ref.String() + "\x00" + event.Files[i].Marker + "\x00" +
				strconv.Itoa(len(event.Files[i].Bytes)) + "\x00" + stamp(event.Files[i].Modified),
		)
	}

	return out.String()
}

// stamp is a modification time as the version of an event holds it.
func stamp(when time.Time) string {
	if when.IsZero() {
		return ""
	}

	return strconv.FormatInt(when.UnixNano(), 10)
}

// Generation is a generation of flag data as the cache directory keeps it: the computed manifest with its
// generation, and the objects it names. It is read-only.
type Generation struct {
	Objects  map[string]GenerationObject
	ETag     string
	Manifest []byte
	Number   uint64
	Revision uint64
}

// GenerationObject is one object of a [Generation].
type GenerationObject struct {
	Kind     string
	Format   string
	Checksum controlplane.Checksum
	Bytes    []byte
}
