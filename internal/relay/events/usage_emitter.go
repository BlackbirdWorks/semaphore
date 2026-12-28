package events

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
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
	// Queued, when not nil, is called after a window handed records to Collect, with the length of the window: the
	// [Dispatcher.FlushUsage] of the runtime.
	Queued func(window time.Duration)
	// Now is the clock of the dates of a window; nil reads [clock.Now]. The length of a window is elapsed time.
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
	queued  func(time.Duration)
	now     func() time.Time
	ticks   <-chan time.Time
	logger  *slog.Logger
	cancel  context.CancelFunc
	done    chan struct{}
	// window is the length of the window in nanoseconds, the smallest flush interval of the exporters of usage records.
	window atomic.Int64
	// period is the length of the window that the loop runs with, zero before Start.
	period  atomic.Int64
	mu      sync.Mutex
	stopped bool
}

// UsageStatus is the state of the per-flag usage counters.
type UsageStatus struct {
	// Flags is the number of flags that have a counter, Pending the number of them that hold a count the next window
	// will report.
	Flags   int `json:"flags"`
	Pending int `json:"pending"`
	// Windows is the number of windows that ended. Queued is the number of usage records the exporters took, Deferred
	// the number they refused (their counts are carried into the next window).
	Windows  int64 `json:"windows"`
	Queued   int64 `json:"queued"`
	Deferred int64 `json:"deferred"`
}

// NewUsageEmitter returns an emitter that is not running: [UsageEmitter.Start] runs its windows.
func NewUsageEmitter(cfg *UsageEmitterConfig) *UsageEmitter {
	return &UsageEmitter{
		ledger:  cfg.Ledger,
		collect: cfg.Collect,
		queued:  cfg.Queued,
		now:     cfg.Now,
		ticks:   cfg.Ticks,
		logger:  nilguard.LoggerOrDiscard(cfg.Logger),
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
// refuse (a full queue) stay in the ledger for the next window. When records were taken, the exporters are asked to
// write them now. It does nothing while no exporter takes usage records.
func (e *UsageEmitter) Flush() {
	if e.FlushTo(e.collect) > 0 && e.queued != nil {
		e.queued(time.Duration(cmp.Or(e.period.Load(), e.window.Load())))
	}
}

// FlushTo ends the window now like [UsageEmitter.Flush], and hands the records to deliver (which reports whether it
// took one) in place of the exporters' queue. It returns the number taken. The loop keeps running.
func (e *UsageEmitter) FlushTo(deliver func(Event) bool) int {
	if !e.ledger.Enabled() {
		return 0
	}

	queued := 0

	records := e.ledger.Drain(e.date())

	// the first record that the hand-over did not finish with: when the hand-over panics, this one and the ones after it
	// stay in the ledger for the next window, and the window ends, so the ledger is never left waiting for it (the
	// panic goes on to the caller, which is guarded: the loop of the windows runs under the poller)
	next := 0

	defer func() {
		for ; next < len(records); next++ {
			e.ledger.Defer(&records[next])
		}

		e.ledger.Ended(queued)
	}()

	// the records that were refused before carry the start of their first window: they go first, so that a queue that
	// has room for part of the batch does not serve the same flags every window
	slices.SortStableFunc(records, func(a, b usage.Record) int { return a.Start.Compare(b.Start) })

	for next < len(records) {
		taken := deliver(records[next].Event())

		if taken {
			queued++
		} else {
			e.ledger.Defer(&records[next])
		}

		next++
	}

	return queued
}

// Start runs the loop of the windows; the end of ctx or [UsageEmitter.Stop] ends it. It does nothing when the loop runs
// already or when the emitter was stopped.
func (e *UsageEmitter) Start(ctx context.Context) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.cancel != nil || e.stopped {
		return
	}

	loopCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.done = make(chan struct{})

	period := cmp.Or(time.Duration(max(e.window.Load(), 0)), DefaultUsageWindow)
	e.period.Store(int64(period))

	go e.run(loopCtx, period, e.done)
}

// Stop ends the loop, waits for it, and ends the last window: the counts of the answers that were served since the last
// tick reach the exporters before they drain. It is safe to call it again.
func (e *UsageEmitter) Stop() {
	e.mu.Lock()
	e.stopped = true
	cancel, done := e.cancel, e.done
	e.mu.Unlock()

	if cancel != nil {
		cancel()
		<-done
	}

	e.Flush()
}

// Stats is a snapshot of the usage counters.
func (e *UsageEmitter) Stats() usage.Stats { return e.ledger.Stats() }

// date is the current date, in UTC.
func (e *UsageEmitter) date() time.Time {
	if e.now == nil {
		return clock.Now()
	}

	return e.now().UTC()
}

// run ends a window at each tick until ctx ends.
func (e *UsageEmitter) run(ctx context.Context, period time.Duration, done chan<- struct{}) {
	defer close(done)

	cfg := &poller.Config{Ticks: e.ticks, Interval: period}

	err := poller.Run(ctx, cfg, func(context.Context) error {
		e.Flush()

		return nil
	})
	if poller.Refused(err) {
		e.logger.LogAttrs(ctx, slog.LevelError, "the usage window loop did not start", slog.Any("error", err))
	}
}
