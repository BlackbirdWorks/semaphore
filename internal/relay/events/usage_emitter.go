package events

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// DefaultUsageWindow is the length of a usage window when no exporter of usage records sets a flush interval: the
// default flush interval of an exporter.
const DefaultUsageWindow = 60 * time.Second

// usageEmitter ends the usage window every flush interval of the exporters of usage records: it drains the counters of
// the ledger and hands one record for each used flag to the dispatcher, which delivers it to those exporters.
type usageEmitter struct {
	ledger *usage.Ledger
	disp   *Dispatcher
	now    func() time.Time
	ticks  <-chan time.Time
	logger *slog.Logger
	// window is the length of the window in nanoseconds, the smallest flush interval of the exporters of usage records.
	window atomic.Int64
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

// flush ends the window now: the counts of the flags that were used go to the exporters, and the ones the exporters
// refuse (a full queue) stay in the ledger for the next window. It does nothing while no exporter takes usage records.
func (e *usageEmitter) flush() {
	if !e.ledger.Enabled() {
		return
	}

	end := e.now().UTC()
	queued := 0

	for _, rec := range e.ledger.Drain(end) {
		if e.disp.Collect(rec.Event(end)) {
			queued++

			continue
		}

		e.ledger.Defer(rec)
	}

	e.ledger.Queued(queued)
}

// run ends a window at each tick until ctx ends.
func (e *usageEmitter) run(ctx context.Context) {
	defer close(e.done)

	cfg := &poller.Config{Ticks: e.ticks, Interval: time.Duration(e.window.Load())}
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultUsageWindow
	}

	err := poller.Run(ctx, cfg, func(context.Context) error {
		e.flush()

		return nil
	})
	if poller.Refused(err) {
		e.logger.LogAttrs(ctx, slog.LevelError, "the usage window loop did not start", slog.Any("error", err))
	}
}

// start runs the loop of the windows; the end of ctx or [usageEmitter.stop] ends it.
func (e *usageEmitter) start(ctx context.Context) {
	e.once.Do(func() {
		loopCtx, cancel := context.WithCancel(ctx)
		e.cancel = cancel
		e.done = make(chan struct{})

		go e.run(loopCtx)
	})
}

// stop ends the loop, waits for it, and ends the last window: the counts of the answers that were served since the
// last tick reach the exporters before they drain.
func (e *usageEmitter) stop() {
	if e.cancel != nil {
		e.cancel()
		<-e.done
	}

	e.flush()
}
