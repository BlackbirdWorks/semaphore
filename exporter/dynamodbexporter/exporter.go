package dynamodbexporter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "dynamodbexporter: ". The classes of a failure of the service are
// [store.ErrUnavailable] and [store.ErrReplied].
var (
	// ErrWrite is wrapped around the failure of the writes of a flush.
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

// errConflict is the failure of a counter write that found a stored total it had not counted, when the flush had no
// round left to write on top of it: the repeat of the flush does.
var errConflict = errors.New("dynamodbexporter: a stored total was not counted yet")

const (
	// DefaultTable is the table of an entry that sets none.
	DefaultTable = dynamoschema.DefaultTable
	// maxInFlight is the number of UpdateItem calls of one flush that run at once.
	maxInFlight = 16
	// rounds is the number of times an item that failed for a reason that may pass is sent in one flush: the first
	// time and one repeat. The SDK client repeats a throttled call by itself, with a backoff, inside each of them.
	rounds = 2
)

const componentExporter = "exporter"

// Exporter writes usage records to DynamoDB. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	Client Client
	Now    func() time.Time
	// Table is the name of the table; empty means [DefaultTable].
	Table string
	// droppedCode is the code of the answers that made the last flush drop items, empty for none.
	droppedCode string
	// ledger holds the running totals of this writer; flushMu serializes the flushes that use it.
	ledger            ledger
	DailyRetention    time.Duration
	LastUsedRetention time.Duration
	// Timeout bounds the calls of one flush, all of them together. Zero means [storekit.DefaultCloudRequestTimeout].
	Timeout time.Duration
	// droppedTotal is the number of items dropped since the start (it is in the log record, there is no stat).
	droppedTotal    int
	HourlyRetention time.Duration
	flushMu         sync.Mutex
	mu              sync.Mutex
	skipping        bool
	noTable         bool
}

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// CheckTable reports whether name (the default for an empty one) is a table name that DynamoDB accepts. The error is
// [ErrInvalidTable].
func CheckTable(name string) error {
	if !storekit.ValidDynamoTable(cmp.Or(name, DefaultTable)) {
		return ErrInvalidTable
	}

	return nil
}

// Tracked is the number of running totals that the exporter holds in memory: the flags of the buckets that are not
// past their end plus one hour. It is bounded by the number of flags and does not grow with the evaluations.
func (e *Exporter) Tracked() int {
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	return e.ledger.tracked()
}

// Export writes the records: one UpdateItem for each last use and each bucket of each flag, with at most
// 16 in flight.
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

	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	counters, err := e.ledger.plan(now, batch, deliveryOf(events[0]))
	if err != nil {
		return err
	}

	items, skipped := itemsOf(table, batch, counters)
	e.noteSkipped(ctx, skipped)

	if len(items) == 0 {
		e.ledger.commit(counters)

		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	err = e.write(ctx, items)
	if err != nil {
		e.ledger.fail(counters)

		return err
	}

	e.ledger.commit(counters)

	return nil
}

func (e *Exporter) timeout() time.Duration {
	if e.Timeout <= 0 {
		return storekit.DefaultCloudRequestTimeout
	}

	return e.Timeout
}

func (e *Exporter) clockNow() time.Time {
	if e.Now != nil {
		return e.Now().UTC()
	}

	return clock.Now().UTC()
}

// write sends the items and settles the answers. Only the items that failed for a reason that may pass are sent
// again within the flush (see [rounds]); one that was applied is never sent again by the flush. A flush that fails
// as a whole is sent again by its manager, with all of its items: see the package documentation for what that counts
// twice.
func (e *Exporter) write(ctx context.Context, items []item) error {
	results := make([]outcome, len(items))
	pending := make([]int, len(items))

	for i := range pending {
		pending[i] = i
	}

	for round := 0; round < rounds && len(pending) > 0; round++ {
		e.fanOut(ctx, items, pending, results)

		again, err := e.settleRound(ctx, items, results)
		if err != nil {
			return err
		}

		pending = again
	}

	e.noteMissing(ctx, false)

	// a flush that fails judges no state change of the drops: the manager sends it again, and the next flush that
	// completes says whether the drops go on
	for _, got := range results {
		if got.state == stateRetry {
			return fmt.Errorf("%w: %w", ErrWrite, got.class)
		}
	}

	var lost drops

	for _, got := range results {
		if got.state == stateRefused {
			lost.add(got.code)
		}
	}

	e.noteDropped(ctx, lost)

	// every item was refused for good: a validator or a limit that refuses all is a failing exporter, not a drop
	if lost.count == len(items) {
		return fmt.Errorf("%w: %w", ErrWrite, store.Replied(lost.code))
	}

	return nil
}

// settleRound reads the answers of one round: it returns the items to send again (those that failed for a reason that
// may pass, and the counters that were written on top of a stored total) or the error of a missing table.
func (e *Exporter) settleRound(ctx context.Context, items []item, results []outcome) ([]int, error) {
	var again []int

	for i, got := range results {
		if got.state == stateMissing {
			return nil, e.missing(ctx)
		}

		if got.state == stateConflict {
			got = e.settleConflict(&items[i], got)
			results[i] = got
		}

		if got.state == stateRetry {
			again = append(again, i)
		}
	}

	return again, nil
}

// settleConflict is the answer to a refused write. A last use that is refused is done. A counter that is refused
// because the store holds a total that this writer has not counted (the flush that wrote it failed, and its records
// were dropped by the manager afterwards) takes that total as counted and is written again on top of it: the total is
// the stored one plus the count of this delivery, so that nothing that landed is lost and nothing is counted twice.
// A refusal that carries no total is done, as before.
func (e *Exporter) settleConflict(target *item, got outcome) outcome {
	written := target.counter
	if written == nil || !got.hasStored {
		return outcome{state: stateDone}
	}

	e.ledger.rebase(written.key, got.stored)
	written.base = got.stored
	*target = counterItem(aws.ToString(target.input.TableName), written)

	return outcome{state: stateRetry, class: errConflict}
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

// missing is the failure of a flush whose table does not exist; it logs when the state changes.
func (e *Exporter) missing(ctx context.Context) error {
	e.noteMissing(ctx, true)

	return ErrMissingTable
}

// drops counts the items that the service refused for a reason that never changes, and the code of the first.
type drops struct {
	code  string
	count int
}

func (d *drops) add(code string) {
	if d.count == 0 {
		d.code = code
	}

	d.count++
}

// noteDropped logs when a flush first drops items that the service refuses for good, and when the code changes or a
// flush drops none again. The record holds the count, the count since the start and the error code, never a key.
func (e *Exporter) noteDropped(ctx context.Context, lost drops) {
	e.mu.Lock()
	changed := lost.code != e.droppedCode
	e.droppedCode = lost.code
	e.droppedTotal += lost.count
	total := e.droppedTotal
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if lost.count > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter drops counts that DynamoDB refuses for good (for example a key over its size limit)",
			slog.Int("items", lost.count), slog.String("code", lost.code), slog.Int("total", total))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter drops no counts again")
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
