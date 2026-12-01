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
	Applier       Applier
	Logger        *slog.Logger
	Now           func() time.Time
	OnGeneration  func(*Generation)
	ClaimGrace    time.Duration
	MaxObjects    int
	MaxTotalBytes int64
}

// unit is one flag set file as the consumer knows it.
type unit struct {
	err    error
	cur    *variant
	ref    flagsource.Ref
	origin string
	id     string
	// version is the version of the content of the last event: the marker of the flag set file and of every file it names.
	version string
	// firstPass is the number of the pass in which the flag set file was first seen.
	firstPass uint64
}

// Consumer holds the flag data. Its state belongs to the goroutine of [Consumer.Run].
type Consumer struct {
	created    time.Time
	applier    Applier
	log        *slog.Logger
	pubOwner   map[string]string
	units      map[flagsource.Ref]*unit
	lastGood   map[string]*variant
	owner      map[string]holder
	keyOwner   map[string]holder
	passCh     chan struct{}
	now        func() time.Time
	used       map[string]struct{}
	ids        map[string]struct{}
	checks     map[string]*checked
	ready      chan struct{}
	lastIgnore string
	lastLogged string
	sum        string
	lastInval  string
	cfg        Config
	stats      Status
	pass       uint64
	gen        uint64
	revision   uint64
	readyOnce  sync.Once
	mu         sync.Mutex
	running    atomic.Bool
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

	return &Consumer{
		log:      logger,
		applier:  conf.Applier,
		now:      nowFn,
		cfg:      conf,
		pass:     1,
		units:    map[flagsource.Ref]*unit{},
		lastGood: map[string]*variant{},
		owner:    map[string]holder{},
		keyOwner: map[string]holder{},
		pubOwner: map[string]string{},
		checks:   map[string]*checked{},
		used:     map[string]struct{}{},
		ready:    make(chan struct{}),
		passCh:   make(chan struct{}),
	}
}

// Run reacts to the events until ctx is done or in is closed, and returns nil then. It is the one goroutine that
// touches the state: it starts none. A second Run while one runs returns [ErrRunning].
func (c *Consumer) Run(ctx context.Context, events <-chan flagsource.Event) error {
	if !c.running.CompareAndSwap(false, true) {
		return ErrRunning
	}

	defer c.running.Store(false)

	for {
		select {
		case <-ctx.Done():
			return nil
		case event, open := <-events:
			if !open {
				return nil
			}

			c.process(ctx, &event)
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
	unt := &unit{ref: ref, origin: origin, id: setObjectName(origin), firstPass: c.pass}
	c.units[ref] = unt

	return unt
}

func (c *Consumer) onSet(event *flagsource.Event) {
	unt := c.touch(event.Set)

	version := versionOf(event)
	if unt.version == version && unt.cur != nil {
		// a repeat of the event that the unit is in already: events are idempotent by their version
		return
	}

	unt.version = version
	unt.cur, unt.err = c.variantOf(event)
}

func (c *Consumer) onUnreadable(event *flagsource.Event) {
	unt := c.touch(event.Set)
	unt.version = versionOf(event)
	unt.cur = nil
	unt.err = flagsource.Problemf("%s", event.Detail)
}

func (c *Consumer) onGone(event *flagsource.Event) {
	delete(c.units, event.Set)
}

// onPass settles the claims of the units as they are at the end of a full pass, and hands a new generation to the
// applier when the content changed.
func (c *Consumer) onPass(ctx context.Context, event *flagsource.Event) {
	defer c.endPass()

	present := make(map[flagsource.Ref]struct{}, len(event.Present))
	for _, ref := range event.Present {
		present[ref] = struct{}{}
	}

	for ref := range c.units {
		if _, ok := present[ref]; !ok {
			delete(c.units, ref)
		}
	}

	c.ids = make(map[string]struct{}, len(c.units))
	for _, unt := range c.units {
		c.ids[unt.id] = struct{}{}
	}

	now := c.now()
	res, invalid, err := c.choose(c.sortedUnits(), now)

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
	c.apply(ctx, res, invalid, now)
	c.pass++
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
		Ready:           true,
		PassesSeen:      c.stats.PassesSeen,
	}
	c.mu.Unlock()

	if changed {
		c.publish(res)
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

// publish hands the new content to the applier and to the cache directory.
func (c *Consumer) publish(res *result) {
	if c.applier != nil {
		c.applier.Submit(&flagruntime.Content{
			Objects: res.content(), Generation: c.gen, Revision: c.revision, CreatedAt: c.created,
		})
	}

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

	out.WriteString(event.Marker)

	for i := range event.Files {
		out.WriteString(
			"\x00" + event.Files[i].Ref.String() + "\x00" + event.Files[i].Marker + "\x00" +
				strconv.Itoa(len(event.Files[i].Bytes)),
		)
	}

	return out.String()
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
