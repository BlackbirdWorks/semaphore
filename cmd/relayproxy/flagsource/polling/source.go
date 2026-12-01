package polling

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Source is the polling change source. It implements [flagsource.Source].
type Source struct {
	log      *slog.Logger
	backends map[string]Backend
	cfg      Config
	now      func() time.Time
	nudge    chan struct{}
	// backing tells that the source waits after failed passes: a nudge is dropped then, so a notification never makes
	// the source poll a store that is failing. A refresh is not dropped.
	backing atomic.Bool

	// The state below belongs to the goroutine of Run (and to Poll): passes are serialised by passMu.
	cache   map[string]*entry
	misses  map[string]miss
	partial map[string]*partialList
	// sent is the last event of each flag set file that the source delivered, as a signature: an event is sent when
	// the signature changes.
	sent       map[flagsource.Ref]string
	lastLogged string
	passNo     uint64
	roundNo    uint64
	passMu     sync.Mutex

	// mu guards what the status reads and the sources.
	mu      sync.Mutex
	sources []SourceSpec
	stats   flagsource.Stats
	// started and ended count the passes that began and ended; endCh is closed when a pass ends; lastErr is the
	// failure of the pass that ended last.
	started uint64
	ended   uint64
	endCh   chan struct{}
	lastErr error
}

// New returns a source. It makes no request.
func New(cfg *Config) (*Source, error) {
	conf := *cfg
	conf.withDefaults()

	sources, err := normalize(conf.Sources, conf.Backends)
	if err != nil {
		return nil, err
	}

	logger := conf.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	nowFn := conf.Now
	if nowFn == nil {
		nowFn = clock.Now
	}

	return &Source{
		log: logger, backends: conf.Backends, cfg: conf, now: nowFn, sources: sources,
		nudge: make(chan struct{}, 1), endCh: make(chan struct{}), cache: map[string]*entry{}, misses: map[string]miss{},
		partial: map[string]*partialList{}, sent: map[flagsource.Ref]string{},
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

// Nudge implements [flagsource.Source]: it asks for a pass now.
func (s *Source) Nudge() bool {
	if s.backing.Load() {
		return false
	}

	s.wake()

	return true
}

func (s *Source) wake() {
	select {
	case s.nudge <- struct{}{}:
	default:
	}
}

// Refresh implements [flagsource.Source]: it runs a pass that starts after the call, and returns when it ended.
func (s *Source) Refresh(ctx context.Context) error {
	s.mu.Lock()
	need := s.started + 1
	s.mu.Unlock()

	s.wake()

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

// Run implements [flagsource.Source]: it runs a pass, waits, and runs the next, until ctx is done.
func (s *Source) Run(ctx context.Context, out chan<- flagsource.Event) error {
	if s.cfg.JitterFraction > 0 && !s.cfg.DisableJitter {
		phase := time.Duration(s.jitterValue() * float64(min(s.cfg.PollInterval, maxStartPhase)))
		if phase > 0 && s.cfg.Scheduler.Wait(ctx, phase, nil) != nil {
			return nil
		}
	}

	fails := 0

	for {
		err := s.Poll(ctx, out)
		if ctx.Err() != nil {
			return nil
		}

		var wait time.Duration

		if err != nil {
			fails++
			wait = s.backoff(fails)
		} else {
			fails = 0
			wait = s.next()
		}

		s.backing.Store(err != nil)

		if s.cfg.Scheduler.Wait(ctx, wait, s.nudge) != nil {
			return nil
		}
	}
}

func (s *Source) jitterValue() float64 {
	if s.cfg.Jitter == nil {
		return 0
	}

	value := s.cfg.Jitter()

	switch {
	case math.IsNaN(value) || value < 0:
		return 0
	case value >= 1:
		return math.Nextafter(1, 0)
	}

	return value
}

// next is the wait before the next pass: the interval spread by the jitter, within its bounds.
func (s *Source) next() time.Duration {
	interval := float64(s.cfg.PollInterval)
	wait := interval

	if s.cfg.JitterFraction > 0 && !s.cfg.DisableJitter {
		wait = interval * (1 + s.cfg.JitterFraction*(2*s.jitterValue()-1))
	}

	upper := time.Duration(interval * (1 + s.cfg.JitterFraction))

	return min(max(time.Duration(wait), MinPollInterval), max(upper, MinPollInterval))
}

// backoff is the wait after the given number of failed passes in a row: the interval doubles, up to the cap, and the
// jitter takes up to half of it.
func (s *Source) backoff(fails int) time.Duration {
	exp := min(max(fails, 0), maxBackoffExp)
	ceiling := min(float64(s.cfg.PollInterval)*math.Pow(backoffFactor, float64(exp)), float64(s.cfg.BackoffMax))

	return max(time.Duration(ceiling*(1-s.jitterValue()/2)), MinPollInterval)
}

// Poll runs one pass and sends its events on out. It is what Run calls, exposed so that a caller can run a pass when
// it wants one. A failed pass sends nothing and returns an error that wraps [ErrPass].
func (s *Source) Poll(ctx context.Context, out chan<- flagsource.Event) error {
	s.passMu.Lock()
	defer s.passMu.Unlock()

	s.mu.Lock()
	s.started++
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

func (s *Source) pass(ctx context.Context, out chan<- flagsource.Event) error {
	events, err := s.compute(ctx)
	if err != nil {
		s.failed(ctx, err)

		return err
	}

	s.passNo++

	for i := range events {
		events[i].Pass = s.passNo

		select {
		case out <- events[i]:
		case <-ctx.Done():
			return fmt.Errorf("polling: %w", ctx.Err())
		}
	}

	s.mu.Lock()
	s.stats.Passes++
	s.stats.LastPass = s.now()
	s.stats.LastError, s.stats.LastErrorAt = "", time.Time{}
	recovered := s.lastLogged != ""
	s.lastLogged = ""
	s.mu.Unlock()

	if recovered {
		s.log.LogAttrs(ctx, slog.LevelInfo, "flag source recovered", slog.Uint64("pass", s.passNo))
	}

	return nil
}

// failed records a failed pass and logs a failure once until it changes.
func (s *Source) failed(ctx context.Context, err error) {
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

	if first {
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
