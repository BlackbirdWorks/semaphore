package events

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// DefaultUsageWindow is the length of a usage window when no exporter of usage records sets a flush interval: the
// default flush interval of an exporter.
const DefaultUsageWindow = 60 * time.Second

// UsageEmitterConfig configures a [UsageEmitter].
type UsageEmitterConfig struct {
	// Ledger holds the counters.
	Ledger *usage.Ledger
	// Collect hands a record to the exporters and reports whether it was taken: the [Dispatcher.Collect] of the
	// runtime. A record that is refused (a full queue, a dispatcher that shut down) keeps its count in the ledger for
	// the next window.
	Collect func(Event) bool
	// Now is the clock of the end of a window; nil is [clock.Now].
	Now func() time.Time
	// Ticks ends a window at each value received, in place of the window length: the clock of the windows for a
	// test. Nil keeps the length.
	Ticks <-chan time.Time
	// Logger receives the logs; nil discards them.
	Logger *slog.Logger
}

// UsageEmitter ends the usage window every flush interval of the exporters of usage records: it drains the counters of
// the ledger and hands one record for each used flag to the exporters.
type UsageEmitter struct {
	ledger  *usage.Ledger
	collect func(Event) bool
	now     func() time.Time
	ticks   <-chan time.Time
	logger  *slog.Logger
	// window is the length of the window in nanoseconds, the smallest flush interval of the exporters of usage records.
	window atomic.Int64
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

// NewUsageEmitter returns an emitter that is not running: [UsageEmitter.Start] runs its windows.
func NewUsageEmitter(cfg *UsageEmitterConfig) *UsageEmitter {
	now := cfg.Now
	if now == nil {
		now = clock.Now
	}

	return &UsageEmitter{
		ledger: cfg.Ledger, collect: cfg.Collect, now: now, ticks: cfg.Ticks, logger: nilguard.LoggerOrDiscard(cfg.Logger),
	}
}

// SetWindow sets the length of the window (the shortest flush interval of the exporters of usage records), and turns
// the counting of the ledger on when it is positive and off when it is zero. A running emitter keeps the length it
// started with.
func (e *UsageEmitter) SetWindow(window time.Duration) {
	e.window.Store(int64(window))
	e.ledger.SetEnabled(window > 0)
}

// Flush ends the window now: the counts of the flags that were used go to the exporters, and the ones the exporters
// refuse (a full queue) stay in the ledger for the next window. It does nothing while no exporter takes usage records.
func (e *UsageEmitter) Flush() {
	if !e.ledger.Enabled() {
		return
	}

	end := e.now().UTC()
	queued := 0

	for _, rec := range e.ledger.Drain(end) {
		if e.collect(rec.Event(end)) {
			queued++

			continue
		}

		e.ledger.Defer(rec)
	}

	e.ledger.Ended(queued)
}

// run ends a window at each tick until ctx ends.
func (e *UsageEmitter) run(ctx context.Context) {
	defer close(e.done)

	cfg := &poller.Config{Ticks: e.ticks, Interval: time.Duration(e.window.Load())}
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultUsageWindow
	}

	err := poller.Run(ctx, cfg, func(context.Context) error {
		e.Flush()

		return nil
	})
	if poller.Refused(err) {
		e.logger.LogAttrs(ctx, slog.LevelError, "the usage window loop did not start", slog.Any("error", err))
	}
}

// Start runs the loop of the windows; the end of ctx or [UsageEmitter.Stop] ends it.
func (e *UsageEmitter) Start(ctx context.Context) {
	e.once.Do(func() {
		loopCtx, cancel := context.WithCancel(ctx)
		e.cancel = cancel
		e.done = make(chan struct{})

		go e.run(loopCtx)
	})
}

// Stop ends the loop, waits for it, and ends the last window: the counts of the answers that were served since the last
// tick reach the exporters before they drain. It is safe to call it again.
func (e *UsageEmitter) Stop() {
	if e.cancel != nil {
		e.cancel()
		<-e.done
	}

	e.Flush()
}

// Stats is a snapshot of the usage counters.
func (e *UsageEmitter) Stats() usage.Stats { return e.ledger.Stats() }
