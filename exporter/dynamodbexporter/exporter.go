package dynamodbexporter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// DefaultTable is the table of an entry that sets none.
	DefaultTable = dynamoschema.DefaultTable
	// maxInFlight is the number of UpdateItem calls of one flush that run at once.
	maxInFlight = 16
	// DefaultRetryInterval is how often the background pass looks for counts that are not written yet (a failed write, a
	// seal that is due) when the relay has no new records to flush: the manager calls Export only with events.
	DefaultRetryInterval = dynamoschema.RetryInterval
	// retryOperation is the operation of the root span of one background pass.
	retryOperation = "retry"
	// closeOperation is the operation of the root span of the last flush of [Exporter.Close].
	closeOperation = "close"
)

const componentExporter = "exporter"

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "dynamodbexporter: ". The classes of a failure of the service are
// [store.ErrUnavailable] and [store.ErrReplied].
var (
	// ErrWrite is wrapped around the failure of [Exporter.Close] to write what was counted. Export never returns it: a
	// batch that is counted is not an error, see [Exporter.Export].
	ErrWrite = errors.New("dynamodbexporter: write failed")
	// ErrNoClient is returned by an export of an exporter that has no client (a literal that was built without one), as
	// the siblings return their ErrClosed for a misuse.
	ErrNoClient = errors.New("dynamodbexporter: no client")
	// ErrMissingTable is the failure of a flush into a table that does not exist. The text is fixed: it names no table,
	// so that nothing of the connection reaches a log.
	ErrMissingTable = errors.New(
		"dynamodbexporter: the usage table does not exist: create it as the DynamoDB exporter page of the user guide " +
			"shows (the relay does not create tables), with the tableName of the entry")
	// ErrInvalidTable is returned for a table name that DynamoDB does not accept.
	ErrInvalidTable = errors.New(
		"dynamodbexporter: the table name is not 3 to 255 characters of A-Z, a-z, 0-9, _, - or dot",
	)
)

// errPanic is the failure of one write that panicked in the client, under [ErrWrite].
var errPanic = errors.New("dynamodbexporter: a write panicked")

// Exporter writes usage records to DynamoDB. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	// Tracing starts the root span of each background pass and of the last flush of Close; the zero value traces
	// nothing.
	Tracing tracing.Providers
	Client  Client
	Now     func() time.Time
	// Ticks, when set, drives the background retry in place of a timer of [Exporter.RetryInterval]: each value is one
	// pass. It is the seam of a test; leave it nil.
	Ticks <-chan time.Time
	// RollUpTicks does the same for the background loop of the roll-up (a loop of its own, with the interval
	// [RollUpInterval]). It is the seam of a test; leave it nil.
	RollUpTicks <-chan time.Time
	// Roller folds the closed buckets this exporter counted in, from the background loop (see the package
	// documentation); nil turns the roll-up off.
	Roller Roller
	// Jitter gives the random part of the roll-up loop (its first wait, and the spread of the interval between rounds),
	// a time up to its argument ([RollUpInterval]); nil takes a random one. It is the seam of a test.
	Jitter func(limit time.Duration) time.Duration
	// stop ends the background retry, and idle is closed when it is over; both are nil while none runs.
	stop context.CancelFunc
	idle chan struct{}

	// logger is the logger that the last export carried, for [Exporter.Close], which has no context.
	logger *slog.Logger
	// gate serializes the write phase of the flushes (a one-slot channel, so that a wait can end with its context); it
	// is made on first use.
	gate chan struct{}
	// Table is the name of the table; empty means [DefaultTable].
	Table string
	// rollClasses are the classes of failure of the roll-up that were logged and have not stopped since.
	rollClasses map[string]struct{}
	// ledger holds the running totals of this writer; ledgerMu guards it (a short lock: no call to the store is made
	// under it).
	ledger ledger
	// RetryInterval is the time between background passes; zero means [DefaultRetryInterval].
	RetryInterval     time.Duration
	DailyRetention    time.Duration
	LastUsedRetention time.Duration
	// Timeout bounds the calls of one flush, all of them together. Zero means [cloudtimeout.Default].
	Timeout time.Duration
	// droppedTotal is the number of items dropped since the start (it is in the log record, there is no stat).
	droppedTotal    int
	HourlyRetention time.Duration
	ledgerMu        sync.Mutex
	mu              sync.Mutex
	skipping        bool
	noTable         bool
}

// drops counts the items that the service refused for a reason that never changes, and the code of the first.
type drops struct {
	code  string
	count int
}

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// CheckTable reports whether name (the default for an empty one) is a table name that DynamoDB accepts. The error is
// [ErrInvalidTable].
func CheckTable(name string) error {
	if !storename.ValidDynamoTable(cmp.Or(name, DefaultTable)) {
		return ErrInvalidTable
	}

	return nil
}

// Stats is the state of the writes of this exporter, see [Stats].
func (e *Exporter) Stats() Stats {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	return e.ledger.snapshot()
}

// Export counts the records and writes the totals. The ledger takes EVERY record of the batch into its running totals
// first (they are the counts of this relay from then on), marks the totals dirty, and then writes the absolute total of
// every dirty key (and the seal of the closed ones, and the last uses that are due): one UpdateItem each, with at most
// 16 in flight. A write that fails leaves its key dirty, and the next flush (an Export, or the background retry) writes
// it again with whatever the total is then.
//
// Once the batch is counted Export returns nil, whatever the writes did: a write that failed, an item that DynamoDB
// refused for good (it is dropped, counted in [Stats] and logged), and a context that ended while the write phase
// waited for an earlier flush (the dirty totals go out with the next flush). The manager keeps the events of an
// Export that failed and sends them again, so an error after the count would count the batch twice. Export fails only
// when nothing was counted: a batch it cannot count (a record that is not a usage record, see
// [usagefold.ErrUnsupportedEvent] and [usagefold.ErrBadRecord]), a table that cannot be, and no client.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		return nil
	}

	table := cmp.Or(e.Table, DefaultTable)

	err := CheckTable(table)
	if err != nil {
		return err
	}

	if e.Client == nil {
		return ErrNoClient
	}

	now := e.clockNow()

	batch, err := usagefold.Fold(events, usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
		LastUsedRetention: e.LastUsedRetention, Now: func() time.Time { return now },
	})
	if err != nil {
		return fmt.Errorf("dynamodbexporter: %w", err)
	}

	e.ledgerMu.Lock()
	skipped, err := e.ledger.absorb(now, batch)
	e.ledgerMu.Unlock()

	if err != nil {
		return err
	}

	// from here the batch is counted: no return below is an error
	e.noteSkipped(ctx, skipped)

	e.mu.Lock()
	e.logger = logctx.From(ctx)
	e.mu.Unlock()

	e.startRetry(ctx)

	if !e.acquire(ctx) {
		return nil
	}

	defer e.release()

	e.flush(ctx, table, now, false)

	return nil
}

// Close writes what is still dirty, one last time, and reports what could not be written. The relay calls it after
// the manager stopped and flushed (see the package documentation). A crash or a kill loses the counts that were
// absorbed since the last successful write of their keys, as any in-memory buffer does.
func (e *Exporter) Close() error {
	e.stopRetry()

	if e.Client == nil {
		return nil
	}

	// the close has no context to end: it waits for a pass that is out
	e.acquire(context.Background())
	defer e.release()

	e.mu.Lock()
	logger := e.logger
	e.mu.Unlock()

	ctx := context.Background()
	if logger != nil {
		ctx = logctx.With(ctx, logger)
	}

	spanName, spanOpts := tracing.Background(tracing.ComponentExporter, closeOperation)

	ctx, span := e.Tracing.Tracer().Start(ctx, spanName, spanOpts...)
	defer span.End()

	e.ledgerMu.Lock()
	agedBefore := e.ledger.stats.Aged
	e.ledgerMu.Unlock()

	e.flush(ctx, cmp.Or(e.Table, DefaultTable), e.clockNow(), true)

	e.ledgerMu.Lock()
	// totals that the final flush aged out (their bucket passed the age cap since the last flush) are lost too
	left := e.ledger.unwritten() + e.ledger.stats.Aged - agedBefore
	e.ledger.stats.Lost += left
	e.ledgerMu.Unlock()

	if left == 0 {
		return nil
	}

	logctx.Component(logctx.From(ctx), componentExporter).LogAttrs(ctx, slog.LevelError,
		"the usage exporter stops with counts that DynamoDB did not take: they are lost", slog.Int("writes", left))

	return fmt.Errorf("%w: %d writes were not made when the exporter closed", ErrWrite, left)
}

// acquire takes the write phase of the flushes; it is false when the context ends first.
func (e *Exporter) acquire(ctx context.Context) bool {
	e.mu.Lock()
	if e.gate == nil {
		e.gate = make(chan struct{}, 1)
	}

	gate := e.gate
	e.mu.Unlock()

	select {
	case gate <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (e *Exporter) release() {
	e.mu.Lock()
	gate := e.gate
	e.mu.Unlock()

	<-gate
}

// startRetry starts the background retry with the first Export. The manager calls Export only when there are new
// records, so a relay that goes quiet would never write the counts of a failed flush: the loop writes them (and makes
// the seals that are due) every [Exporter.RetryInterval], and only when there is something to write. It runs until
// [Exporter.Close].
func (e *Exporter) startRetry(ctx context.Context) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.stop != nil {
		return
	}

	loopCtx, stop := context.WithCancel(logctx.With(context.WithoutCancel(ctx), logctx.From(ctx)))
	idle := make(chan struct{})
	e.stop, e.idle = stop, idle

	e.startRollUp(loopCtx)

	go func() {
		defer close(idle)

		err := poller.Run(loopCtx, &poller.Config{
			Interval: cmp.Or(e.RetryInterval, DefaultRetryInterval), Ticks: e.Ticks,
			Wake: nil,
			Wait: nil,
			Rand: nil,
			Backoff: poller.Backoff{
				Rand:   nil,
				Base:   0,
				Factor: 0,
				Max:    0,
				Floor:  0,
			},
			Spread:      0,
			MinWait:     0,
			StartSpread: 0,
			Immediate:   false,
		}, e.retry)
		// the end of the context (Close) is the normal stop; a refused interval means the loop never ran
		if poller.Refused(err) {
			logctx.Component(logctx.From(loopCtx), componentExporter).LogAttrs(loopCtx, slog.LevelError,
				"the usage exporter could not start its background retry", slogkit.Err(err))
		}
	}()
}

// stopRetry ends the background retry and waits for its pass to end. It cancels the roll-up loop too (it shares the
// context) and does not wait for it: a fold in flight ends with its context, and holds nothing that Close needs.
func (e *Exporter) stopRetry() {
	e.mu.Lock()
	stop, idle := e.stop, e.idle
	e.stop, e.idle = nil, nil
	e.mu.Unlock()

	if stop == nil {
		return
	}

	stop()
	<-idle
}

// retry is one background pass: it writes what the ledger holds dirty or due. It makes a root span of its own, never
// under the span of an export, and only when there is work. The roll-up has a loop of its own (see
// [Exporter.rollRound]), so that a long fold never delays the writes and the seals of this relay.
func (e *Exporter) retry(ctx context.Context) error {
	e.retryWrites(ctx)

	return nil
}

func (e *Exporter) retryWrites(ctx context.Context) {
	if !e.acquire(ctx) {
		return
	}

	defer e.release()

	now := e.clockNow()

	e.ledgerMu.Lock()
	due := e.ledger.due(now)
	e.ledgerMu.Unlock()

	if !due {
		return
	}

	spanName, spanOpts := tracing.Background(tracing.ComponentExporter, retryOperation)

	ctx, span := e.Tracing.Tracer().Start(ctx, spanName, spanOpts...)
	defer span.End()

	e.flush(ctx, cmp.Or(e.Table, DefaultTable), now, false)
}

// flush writes the plan of the ledger and settles the answers. The caller holds the write phase (see
// [Exporter.acquire]); the ledger is locked only to plan and to settle, not while the calls are out, so that an Export
// can count its batch meanwhile.
func (e *Exporter) flush(ctx context.Context, table string, now time.Time, final bool) {
	e.ledgerMu.Lock()
	aged := e.ledger.stats.Aged
	counters, lasts := e.ledger.plan(now, final)
	agedNow, total := e.ledger.stats.Aged-aged, e.ledger.stats.Aged
	items := itemsOf(table, e.ledger.writer, counters, lasts)
	e.ledgerMu.Unlock()

	if agedNow > 0 {
		logctx.Component(logctx.From(ctx), componentExporter).LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter drops counts that stayed unwritten for over 24 hours after their bucket ended",
			slog.Int("totals", agedNow), slog.Int("total", total))
	}

	if len(items) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	results := e.write(ctx, items)

	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	e.settle(ctx, now, items, results)
}

func (e *Exporter) timeout() time.Duration {
	if e.Timeout <= 0 {
		return cloudtimeout.Default
	}

	return e.Timeout
}

func (e *Exporter) clockNow() time.Time {
	if e.Now != nil {
		return e.Now().UTC()
	}

	return clock.Now().UTC()
}

// write sends the items once, with at most 16 in flight. An item that fails stays dirty in the ledger and is sent
// again by the next flush.
func (e *Exporter) write(ctx context.Context, items []item) []outcome {
	results := make([]outcome, len(items))
	pending := make([]int, len(items))

	for i := range pending {
		pending[i] = i
	}

	e.fanOut(ctx, items, pending, results)

	return results
}

// settle gives the answers to the ledger and logs what failed and what was dropped (once for the flush, with counts).
func (e *Exporter) settle(ctx context.Context, now time.Time, items []item, results []outcome) {
	var (
		lost    drops
		failed  int
		missing bool
		class   error
	)

	for i, got := range results {
		ok := got.state == stateDone

		if got.state == stateRefused {
			lost.add(got.code)
		}

		if got.state == stateMissing {
			missing = true
		}

		if ok {
			e.ledger.stats.Written++
		}

		if got.state == stateRetry || got.state == stateMissing {
			failed++

			class = cmp.Or(class, got.class)
		}

		if items[i].counter != nil {
			e.ledger.settleCounter(items[i].counter, ok, got.state == stateRefused)

			continue
		}

		e.ledger.settleLast(*items[i].last, ok || got.state == stateRefused, now)
	}

	e.ledger.stats.Failed += failed

	e.noteMissing(ctx, missing)

	if failed > 0 {
		logctx.Component(logctx.From(ctx), componentExporter).LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter could not write some counts: they are kept and written again by the next flush",
			slog.Int("failed", failed), slog.Int("writes", len(items)), slog.Int("dirty", e.ledger.remaining()),
			slogkit.Err(class))
	}

	e.noteDropped(ctx, lost)
}

// fanOut sends the pending items with at most 16 in flight and waits for all workers before it returns. A
// table that does not exist stops the sending of the rest. The workers write the slots of their own items only.
func (e *Exporter) fanOut(ctx context.Context, items []item, pending []int, results []outcome) {
	// the sending stops at once for a missing table: the items that were not sent get the error of the stop
	ctx, stop := context.WithCancel(ctx)
	defer stop()

	jobs := make(chan int, len(pending))
	for _, i := range pending {
		jobs <- i
	}

	close(jobs)

	var group sync.WaitGroup

	for range min(maxInFlight, len(pending)) {
		group.Go(func() {
			for i := range jobs {
				results[i] = send(ctx, e.Client, items[i])
				if results[i].state == stateMissing {
					stop()
				}
			}
		})
	}

	group.Wait()
}

func (d *drops) add(code string) {
	if d.count == 0 {
		d.code = code
	}

	d.count++
}

// noteDropped logs the items that a flush dropped because the service refuses them for good (see [stateRefused]). A
// dropped item is never sent again, so each one is in one record only: the count, the count since the start and the
// error code, never a key.
func (e *Exporter) noteDropped(ctx context.Context, lost drops) {
	if lost.count == 0 {
		return
	}

	e.mu.Lock()
	e.droppedTotal += lost.count
	total := e.droppedTotal
	e.mu.Unlock()

	logctx.Component(logctx.From(ctx), componentExporter).LogAttrs(ctx, slog.LevelWarn,
		"the usage exporter drops counts that DynamoDB refuses for good (for example a key over its size limit)",
		slog.Int("items", lost.count), slog.String("code", lost.code), slog.Int("total", total))
}

// noteSkipped logs when a flush first leaves out flags that DynamoDB cannot hold, and when a flush has none again; a
// flush that leaves out some while the last did too logs nothing. The record holds the count, never a name.
func (e *Exporter) noteSkipped(ctx context.Context, skipped int) {
	e.mu.Lock()
	changed := (skipped > 0) != e.skipping
	e.skipping = skipped > 0
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if skipped > 0 {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter leaves out flags whose flag set or key DynamoDB cannot store (empty or too long flag key, "+
				"invalid UTF-8, too long flag set)",
			slog.Int("flags", skipped),
		)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter has no flags it must leave out again")
}

// noteMissing logs when the table goes missing and when it is there again.
func (e *Exporter) noteMissing(ctx context.Context, missing bool) {
	e.mu.Lock()
	changed := missing != e.noTable
	e.noTable = missing
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if missing {
		logger.LogAttrs(
			ctx,
			slog.LevelError,
			"the usage exporter finds no table to write to",
			slogkit.Err(ErrMissingTable),
		)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter finds its table again")
}
