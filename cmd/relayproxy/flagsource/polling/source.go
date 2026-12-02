package polling

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The span of a pass, and its attributes. The attributes name places that the operator configured and counts: no key of
// an object, no content.
const (
	tracingScope     = "github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	passSpanName     = "flagsource.pass"
	attrConnections  = "semaphore.flagsource.connections"
	attrPrefixes     = "semaphore.flagsource.prefixes"
	attrListed       = "semaphore.flagsource.listed"
	attrChanged      = "semaphore.flagsource.changed"
	attrIncomplete   = "semaphore.flagsource.incomplete"
	attrResult       = "semaphore.flagsource.result"
	resultOK         = "ok"
	resultIncomplete = "incomplete"
	resultFailed     = "failed"
)

// Source is the polling change source. It implements [flagsource.Source].
type Source struct {
	lastErr error
	log     *slog.Logger
	misses  map[string]miss
	now     func() time.Time
	nudge   chan struct{}
	endCh   chan struct{}
	// def is the flag set of the bootstrap file, nil when the file has none.
	def     *flagsource.SetFile
	cache   map[string]*entry
	partial map[string]*partialList
	// perKeyFolders are the folders (connection and folder) whose wanted keys were not all in the pages of their listing,
	// with the pass that found it: they are asked for one by one while a flag set file names a key in them, and listed
	// again after perKeyRetryPasses passes. Nothing is shared.
	perKeyFolders map[string]uint64
	sent          map[flagsource.Ref]string
	backends      map[string]Backend
	// claimed holds the flag set files whose claims the consumer knows: their own bytes were sent.
	claimed    map[flagsource.Ref]struct{}
	lastLogged string
	sources    []SourceSpec
	stats      flagsource.Stats
	cfg        Config
	roundNo    uint64
	// defRev counts the changes of def: the marker of its flag set file.
	defRev  uint64
	started uint64
	ended   uint64
	passMu  sync.Mutex
	mu      sync.Mutex
	backing atomic.Bool
	// running tells that a [Source.Run] runs.
	running atomic.Bool
}

// New returns a source. It makes no request.
func New(cfg *Config) (*Source, error) {
	conf := *cfg
	conf.withDefaults()

	sources, err := normalize(conf.Sources, conf.Backends)
	if err != nil {
		return nil, err
	}

	logger := nilguard.LoggerOrDiscard(conf.Logger)

	nowFn := conf.Now
	if nowFn == nil {
		nowFn = clock.Now
	}

	return &Source{
		log:      logger,
		backends: conf.Backends,
		cfg:      conf,
		now:      nowFn,
		def:      conf.Default,
		sources:  sources,
		nudge: make(
			chan struct{},
			1,
		),
		endCh:         make(chan struct{}),
		cache:         map[string]*entry{},
		misses:        map[string]miss{},
		partial:       map[string]*partialList{},
		perKeyFolders: map[string]uint64{},
		sent:          map[flagsource.Ref]string{},
		claimed:       map[flagsource.Ref]struct{}{},
	}, nil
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
	defer s.mu.Unlock()

	changed := !slices.Equal(s.sources, next)
	s.sources = next

	return changed, nil
}

// SetDefault replaces the flag set of the `flags` section of the bootstrap file (nil removes it). It tells whether it
// differs from the one the source had.
func (s *Source) SetDefault(def *flagsource.SetFile) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	changed := !reflect.DeepEqual(s.def, def)
	if changed {
		s.defRev++
	}

	s.def = def

	return changed
}

// Nudge implements [flagsource.Source]: it asks for a pass now.
func (s *Source) Nudge() bool {
	if s.backing.Load() {
		return false
	}

	s.wake()

	return true
}

// Refresh implements [flagsource.Source]: it runs a pass that starts after the call, and returns when it ended.
func (s *Source) Refresh(ctx context.Context) error {
	// the call is made under the lock that a pass takes when it starts: the pass that starts after it is the one that
	// answers it, and the one that started before it is not mistaken for it
	s.mu.Lock()
	need := s.started + 1

	s.wake()
	s.mu.Unlock()

	for {
		s.mu.Lock()
		if s.ended >= need {
			err := s.lastErr
			s.mu.Unlock()

			return err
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

// Stats implements [flagsource.Source].
func (s *Source) Stats() flagsource.Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.stats
}

// Run implements [flagsource.Source]: it runs a pass, waits, and runs the next, until ctx is done, and returns
// nil then.
// A second Run while one runs returns [ErrRunning]; a schedule the poller refuses (a negative interval) is returned,
// never dropped: a loop that does not run must not be silent.
func (s *Source) Run(ctx context.Context, out chan<- flagsource.Event) error {
	if !s.running.CompareAndSwap(false, true) {
		return ErrRunning
	}

	defer s.running.Store(false)

	// the first pass follows the start phase; a failed pass waits longer and longer, a pass that works resets that
	err := poller.Run(ctx, s.loopConfig(), func(ctx context.Context) error {
		err := s.Poll(ctx, out)

		s.backing.Store(err != nil)

		return err
	})
	if err != nil && (ctx.Err() == nil || poller.Refused(err)) {
		return fmt.Errorf("polling: the poll loop did not run: %w", err)
	}

	return nil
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

// Poll runs one pass and sends its events on out. It is what Run calls, exposed so that a caller can run a pass when
// it wants one. A failed pass sends nothing and returns an error that wraps [ErrPass].
func (s *Source) Poll(ctx context.Context, out chan<- flagsource.Event) error {
	s.passMu.Lock()
	defer s.passMu.Unlock()

	s.mu.Lock()
	s.started++
	// a request for a pass that came before this one starts is answered by it: it must not leave a second pass behind
	select {
	case <-s.nudge:
	default:
	}
	s.mu.Unlock()

	err := s.pass(ctx, out)

	s.mu.Lock()
	s.ended = s.started
	s.lastErr = err
	close(s.endCh)
	s.endCh = make(chan struct{})
	s.mu.Unlock()

	return err
}

// loopConfig is the schedule of the passes: the interval spread by the jitter, a backoff after a failed pass, the start
// phase that spreads the replicas, and the nudge.
func (s *Source) loopConfig() *poller.Config {
	cfg := &poller.Config{
		Interval:  s.cfg.PollInterval,
		MinWait:   MinPollInterval,
		Immediate: true,
		Wake:      s.nudge,
		Wait:      s.cfg.Scheduler.Wait,
		Rand:      s.jitterValue,
		Backoff: poller.Backoff{
			// a cap below the doubled interval is the first wait of a failed pass
			Base:   backoffBase(s.cfg.PollInterval, s.cfg.BackoffMax),
			Factor: backoffFactor,
			Max:    s.cfg.BackoffMax,
			Floor:  backoffFloor,
			// the jitter takes up to half of the wait: the share that stays is 1 minus half of the jitter value
			Rand: func() float64 { return 1 - s.jitterValue() },
		},
	}

	if s.cfg.JitterFraction > 0 && !s.cfg.DisableJitter {
		cfg.Spread = s.cfg.JitterFraction
		cfg.StartSpread = min(s.cfg.PollInterval, maxStartPhase)
	}

	return cfg
}

func (s *Source) wake() {
	select {
	case s.nudge <- struct{}{}:
	default:
	}
}

func (s *Source) jitterValue() float64 {
	if s.cfg.Jitter == nil {
		return 0
	}

	return poller.Clamp(s.cfg.Jitter())
}

func (s *Source) pass(ctx context.Context, out chan<- flagsource.Event) error {
	ctx, span := s.cfg.Tracing.Start(ctx, tracingScope, passSpanName, trace.SpanKindInternal)
	defer span.End()

	res, err := s.compute(ctx)
	if err != nil {
		s.failed(ctx, err, false)
		s.endPass(span, nil, err)

		return err
	}

	for i := range res.events {
		select {
		case out <- res.events[i]:
		case <-ctx.Done():
			err = fmt.Errorf("polling: %w", ctx.Err())
			s.endPass(span, res, err)

			return err
		}
	}

	s.mu.Lock()
	s.stats.Passes++
	s.stats.LastPass = s.now()
	s.mu.Unlock()

	if len(res.trouble) > 0 {
		// the pass delivered what it could: the places that failed stay as they were, and the failure is recorded
		err = fmt.Errorf("%w: %s", ErrPass, strings.Join(res.trouble, "; "))
		s.failed(ctx, err, true)
		s.endPass(span, res, err)

		return err
	}

	s.endPass(span, res, nil)

	s.mu.Lock()
	s.stats.LastError, s.stats.LastErrorAt = "", time.Time{}
	recovered := s.lastLogged != ""
	s.lastLogged = ""
	s.mu.Unlock()

	if recovered {
		s.log.LogAttrs(ctx, slog.LevelInfo, "flag source recovered")
	}

	return nil
}

// endPass puts the outcome of a pass on its span: where it looked, what it listed, what changed, and the result. A
// pass that failed, or that delivered only in part, has the error status; the description is the class of the failure,
// never its text. It builds nothing when the span records nothing.
func (s *Source) endPass(span tracing.Span, res *passResult, err error) {
	if !span.IsRecording() {
		return
	}

	s.mu.Lock()
	sources := slices.Clone(s.sources)
	s.mu.Unlock()

	connections := make([]string, 0, len(sources))
	prefixes := make([]string, 0, len(sources))

	for _, src := range sources {
		if !slices.Contains(connections, src.Connection) {
			connections = append(connections, src.Connection)
		}

		prefixes = append(prefixes, src.Prefix+src.Key)
	}

	attrs := []attribute.KeyValue{
		attribute.StringSlice(attrConnections, connections),
		attribute.StringSlice(attrPrefixes, prefixes),
		attribute.String(attrResult, resultOK),
	}

	switch {
	case err == nil:
	case res == nil:
		attrs[2] = attribute.String(attrResult, resultFailed)

		span.SetStatus(codes.Error, resultFailed)
	default:
		attrs[2] = attribute.String(attrResult, resultIncomplete)

		span.SetStatus(codes.Error, resultIncomplete)
	}

	if res != nil {
		// the last event of a pass is its end: the others are what changed
		attrs = append(attrs,
			attribute.Int(attrListed, res.listed),
			attribute.Int(attrChanged, max(len(res.events)-1, 0)),
			attribute.Int(attrIncomplete, len(res.trouble)))
	}

	span.SetAttributes(attrs...)
}

// failed records a failed pass, or a pass that failed in part, and logs a failure once until it changes.
func (s *Source) failed(ctx context.Context, err error, partial bool) {
	if ctx.Err() != nil {
		return
	}

	msg := err.Error()

	s.mu.Lock()
	s.stats.Failures++
	s.stats.LastError, s.stats.LastErrorAt = msg, s.now()
	first := msg != s.lastLogged
	s.lastLogged = msg
	s.mu.Unlock()

	switch {
	case !first:
	case partial:
		s.log.LogAttrs(
			ctx,
			slog.LevelWarn,
			"flag source: part of the pass failed, what could not be read stays as it was",
			slog.String("error", msg),
		)
	default:
		s.log.LogAttrs(ctx, slog.LevelWarn, "flag source: the pass failed, the previous state stays",
			slog.String("error", msg))
	}
}

// signature of the state a flag set file was sent in.
func signature(parts ...string) string { return strings.Join(parts, "\x00") }

// sortedRefs returns the refs in key order.
func sortedRefs(refs []flagsource.Ref) []flagsource.Ref {
	slices.SortFunc(refs, func(a, b flagsource.Ref) int { return strings.Compare(a.String(), b.String()) })

	return refs
}
