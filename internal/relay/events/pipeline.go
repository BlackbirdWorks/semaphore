package events

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// Pipeline is the behaviour of the queue of one exporter: what a full queue does, the limit of a batch in bytes, the
// retry of a failed export and the drain deadline. The zero value is the behaviour before these settings existed:
// a full queue drops the new event, no byte limit, a failed batch stays for the next flush, the drain deadline of the
// dispatcher.
type Pipeline struct {
	// Overflow is one of the bootstrap.Overflow* policies; empty is dropNewest.
	Overflow string
	// Retry is the retry of a failed export; its zero value turns the retry of the pipeline off.
	Retry RetryPolicy
	// BlockTimeout is the longest wait of the block policy for room in the queue.
	BlockTimeout time.Duration
	// DrainTimeout is the deadline of the drain of the exporter; zero is the one of the dispatcher.
	DrainTimeout time.Duration
	// MaxBytes cuts a batch at that size (see [exporter.EventSize]) and sets the byte limit of the queue (see
	// [exporter.Config.MaxBytes]); zero is [exporter.DefaultMaxBytes].
	MaxBytes int64
}

// RetryPolicy is the retry of a failed export: MaxAttempts counts the first attempt (0 is one attempt, like 1: a failed
// batch then follows Drop), the wait before a retry starts at InitialBackoff, doubles up to MaxBackoff and carries
// jitter, and the waits of one batch add up to MaxElapsed at most (0: no cap).
type RetryPolicy struct {
	// Drop makes a batch that exhausts the retry dropped and counted as retry_exhausted; the default keeps it for
	// the next flush of the engine manager.
	Drop           bool
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	MaxElapsed     time.Duration
}

// PipelineOf reads the pipeline settings of an exporter entry. The bootstrap loader has applied the defaults.
func PipelineOf(exp *bootstrap.Exporter) Pipeline {
	pipe := Pipeline{Overflow: exp.OverflowPolicy}

	if exp.BlockTimeout != nil {
		pipe.BlockTimeout = time.Duration(*exp.BlockTimeout)
	}

	if exp.DrainTimeout != nil {
		pipe.DrainTimeout = time.Duration(*exp.DrainTimeout)
	}

	if exp.MaxBytes != nil {
		pipe.MaxBytes = int64(*exp.MaxBytes)
	}

	if retry := exp.Retry; retry != nil {
		pipe.Retry.Drop = retry.OnExhausted == bootstrap.RetryDrop

		if retry.MaxAttempts != nil {
			pipe.Retry.MaxAttempts = *retry.MaxAttempts
		}

		if retry.InitialBackoff != nil {
			pipe.Retry.InitialBackoff = time.Duration(*retry.InitialBackoff)
		}

		if retry.MaxBackoff != nil {
			pipe.Retry.MaxBackoff = time.Duration(*retry.MaxBackoff)
		}

		if retry.MaxElapsed != nil {
			pipe.Retry.MaxElapsed = time.Duration(*retry.MaxElapsed)
		}
	}

	return pipe
}

// errHalted is returned instead of an attempt that the drain deadline of the exporter forbids: the events stay with
// the engine manager, which is closing, and the instance counts them as drain drops.
var errHalted = errors.New("events: the drain deadline passed, no new attempt")

// halted says whether the drain deadline of the exporter passed.
func (c *countingExporter) halted() bool {
	select {
	case <-c.halt:
		return true
	default:
		return false
	}
}

const (
	// backoffFactor is the growth of the wait of a retry.
	backoffFactor = 2
	// jitterFloor is the share of the backoff that a wait always keeps: the wait is in [floor, 1] of it.
	jitterFloor = 0.5
)

// policy is the overflow policy, with the default.
func (p *Pipeline) policy() string {
	if p.Overflow == "" {
		return bootstrap.OverflowDropNewest
	}

	return p.Overflow
}

// flushStart is the time the budget of the retry of the batch runs from: the first attempt of the flush that the
// batch belongs to, shared by the batches the byte limit cut it into, or now for a call outside a numbered flush.
func (c *countingExporter) flushStart(ctx context.Context) time.Time {
	id := exporter.FlushID(ctx)
	if id == 0 {
		return c.now()
	}

	c.flushMu.Lock()
	defer c.flushMu.Unlock()

	if id != c.flushID {
		c.flushID, c.flushAt = id, c.now()
	}

	return c.flushAt
}

// exportBatch exports one batch, retrying a failure as the policy says: the waits and the time of the attempts of the
// flush add up to MaxElapsed at most. A batch that fails through every attempt is handed back to the engine
// manager, which keeps it for its next flush, or with the policy drop is dropped, counted and reported as exported.
// A retry that the drain deadline ends returns the error: the events stay with the manager, which is closing.
func (c *countingExporter) exportBatch(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	retry := &c.pipe.Retry
	if retry.MaxAttempts <= 0 {
		return c.single(ctx, events)
	}

	start := c.flushStart(ctx)
	backoff := c.retryBackoff()

	// The slice of a call belongs to the exporter, which may keep, reorder or empty it (see [exporter.Exporter]), so
	// what a retry hands over must not be the slice the first attempt gave away. The wrapper keeps a copy of its own
	// before the first attempt (the only copy; made only when a retry can happen) and gives each retry a copy of that.
	given := events
	if retry.MaxAttempts > 1 {
		events = slices.Clone(events)
	}

	for attempt := 1; ; attempt++ {
		// after the drain deadline no attempt starts; one in flight may finish
		if c.halted() {
			return errHalted
		}

		send := given
		if attempt > 1 {
			send = slices.Clone(events)
		}

		err := c.attempt(ctx, send)
		if err == nil {
			return nil
		}

		wait := backoff.Wait(attempt)

		if attempt >= retry.MaxAttempts || retry.MaxElapsed > 0 && c.now().Sub(start)+wait > retry.MaxElapsed {
			return c.exhaust(ctx, len(events), attempt, err)
		}

		// the end of the context or the drain deadline (halt wakes the wait early) ends the retries: the failure of
		// the last attempt is the result
		if c.wait(ctx, wait, c.halt) != nil || c.halted() {
			return err
		}
	}
}

// single is one attempt, then the rule of onExhausted: the export of a pipeline without retry.
func (c *countingExporter) single(ctx context.Context, events []exporter.ExportableEvent) error {
	if c.halted() {
		return errHalted
	}

	err := c.attempt(ctx, events)
	if err != nil && c.pipe.Retry.Drop {
		return c.exhaust(ctx, len(events), 1, err)
	}

	if err != nil {
		// no retry is set: the failure of the flush is told like the one of a spent retry (once, not for each flush)
		c.logFailure(ctx, len(events), 1, err, true)
	}

	return err
}

// retryBackoff is the wait between the attempts of a batch: it starts at InitialBackoff, doubles up to MaxBackoff (an
// hour when there is none), and keeps half to all of it. Only Delay and Wait run on it, never Run or Validate: an
// InitialBackoff above the limit is capped by Delay already on the first wait (bootstrap refuses that config; only a
// direct use of the package gets here), and a negative one is no wait.
func (c *countingExporter) retryBackoff() poller.Backoff {
	limit := c.pipe.Retry.MaxBackoff
	if limit <= 0 {
		limit = time.Hour
	}

	return poller.Backoff{
		Base:   c.pipe.Retry.InitialBackoff,
		Factor: backoffFactor,
		Max:    limit,
		Floor:  jitterFloor,
		Rand:   c.rnd,
	}
}

// exhaust ends the retry of a batch: with the policy drop the batch is dropped and counted, otherwise the error goes
// back to the engine manager, which keeps the events.
func (c *countingExporter) exhaust(ctx context.Context, count, attempts int, err error) error {
	keep := !c.pipe.Retry.Drop

	c.logFailure(ctx, count, attempts, err, keep)

	if keep {
		return err
	}

	dropped := uint64(max(count, 0))

	c.instance.exhausted.Add(dropped)
	c.name.exhausted.Add(dropped)

	return nil
}

// logFailure tells a failed batch by the rule of the failure log: a line for a failure of a new class, one when its
// message changes (a minute apart at most) and a reminder now and then, never one line for each flush.
func (c *countingExporter) logFailure(ctx context.Context, count, attempts int, err error, keep bool) {
	if c.checking != nil && c.checking.Load() {
		return // the start check still retries this failure and tells it once
	}

	class := classify(err)

	logger := logctx.From(ctx)
	attrs := []slog.Attr{
		slog.Int("events", count), slog.Int("attempts", attempts), slog.String("class", string(class)),
		slogkit.Err(err),
	}

	if class := failureClass(err); class != connectcheck.ClassOther {
		attrs = append(
			attrs,
			slog.String("connectionError", string(class)),
			slog.String("cause", connectcheck.Cause(class)),
		)
	}

	verdict := c.failures.note(class, err.Error(), c.clockNow())

	switch {
	case verdict.kind == failureQuiet:
		// the same failure as the last line: its counters (drops, flush failures) carry the rest
	case verdict.kind == failureReminder:
		attrs = append(attrs, slog.Int("failedFlushes", verdict.failed))
		logger.LogAttrs(ctx, failureLevel(keep), "the export still fails: the failure goes on", attrs...)
	case keep:
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"a batch is kept for the next flush: the export failed through every attempt",
			append(attrs, slog.Bool("messageChanged", verdict.kind == failureChanged))...)
	default:
		logger.LogAttrs(
			ctx,
			slog.LevelError,
			"a batch is dropped: the export failed through every attempt",
			append(attrs, slog.Bool("messageChanged", verdict.kind == failureChanged))...)
	}
}

// failureLevel is the level of the log of a failure that goes on: a batch that is kept is a warning, one that is
// dropped is an error.
func failureLevel(keep bool) slog.Level {
	if keep {
		return slog.LevelWarn
	}

	return slog.LevelError
}

// clockNow is the injected clock of the instance, the package clock for an instance that was not launched by a
// dispatcher.
func (c *countingExporter) clockNow() time.Time {
	if c.now != nil {
		return c.now()
	}

	return clock.Now()
}
