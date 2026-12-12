package mongoexporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "mongoexporter: ". The classes of a failure of the server are
// [store.ErrUnavailable] and [store.ErrReplied].
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("mongoexporter: closed")
	// ErrWrite is wrapped around the failure of the bulk writes of a flush.
	ErrWrite = errors.New("mongoexporter: write failed")
	// ErrUnacknowledged is the failure of a write concern that does not acknowledge writes (w=0): the driver answers
	// a bulk that the server refused with no error then, so counts would be reported as stored that are not. The
	// relay refuses such a URI when it makes the client; the database refuses an unacknowledged bulk result too.
	ErrUnacknowledged = errors.New("mongoexporter: the write concern is unacknowledged (w=0)")
	// ErrCloseTimeout is returned by Close when the client did not disconnect within [Exporter.CloseTimeout]; the
	// driver ends the disconnect by itself later.
	ErrCloseTimeout = errors.New("mongoexporter: the disconnect of the client took too long")
)

// The error codes of the server that the exporter tells apart in a write error of one operation.
const (
	// duplicateKey (E11000): two relays upsert the same new key at once and the loser gets this although the document
	// now exists. The operation is repeated once.
	duplicateKey = 11000
	// badValue (2) is, for these operations, the $inc that would overflow the count; typeMismatch (14) is the $inc on
	// a count that holds no number; validationFailed (121) is the validator of the collection that refuses the
	// document; objectTooLarge (10334) is a document over the BSON size limit.
	badValue         = 2
	typeMismatch     = 14
	validationFailed = 121
	objectTooLarge   = 10334
)

// ensureEvery is the least time between two checks of the indexes.
const ensureEvery = time.Hour

const componentExporter = "exporter"

// Exporter writes usage records to MongoDB. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	ensured time.Time
	client  Database
	Dial    func() (Database, error)
	Now     func() time.Time
	// failing holds the roles of the helper indexes that the server refused at the last check.
	failing map[string]bool
	// pending is the setup of the client that is in flight, nil for none.
	pending *setup
	// KeyPrefix is the start of the two collection names; empty means [DefaultKeyPrefix].
	KeyPrefix         string
	HourlyRetention   time.Duration
	DailyRetention    time.Duration
	LastUsedRetention time.Duration
	// Timeout bounds the database calls of one flush, the check of the indexes included. Zero means
	// [storekit.DefaultCloudRequestTimeout].
	Timeout time.Duration
	// CloseTimeout bounds the wait of Close for the client to disconnect (the driver can take as long as its connect
	// timeout on a server that does not answer, or as long as its heartbeat interval when the monitor misses the
	// signal to stop). Zero means 25 seconds.
	CloseTimeout time.Duration
	// droppedCode is the code of the write errors that made the last flush drop operations, zero for none.
	droppedCode int
	// droppedTotal is the number of operations dropped since the start (it is in the log record, there is no stat).
	droppedTotal int
	mu           sync.Mutex
	closed       bool
	skipping     bool
}

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// Close closes the client, if one was made, and waits at most [Exporter.CloseTimeout] for it. A client that a flush is
// still making is closed by that setup when it arrives. Exports after it fail with [ErrClosed].
func (e *Exporter) Close() error {
	e.mu.Lock()
	e.closed = true

	client := e.client
	e.client = nil
	e.mu.Unlock()

	if client != nil && !closeWithin(context.Background(), e.closeTimeout(), client.Close) {
		return ErrCloseTimeout
	}

	return nil
}

// Export writes the records: the last uses, then the buckets, each as one unordered bulk write.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		return nil
	}

	names, err := collectionsOf(e.KeyPrefix)
	if err != nil {
		return err
	}

	now := e.clockNow()

	batch, err := usagefold.Fold(events, usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
		LastUsedRetention: e.LastUsedRetention, Now: func() time.Time { return now },
	})
	if err != nil {
		return fmt.Errorf("mongoexporter: %w", err)
	}

	if len(batch.Sets) == 0 {
		return nil
	}

	// the bound of the flush starts before the client is made: the setup of a URI can block for long (DNS lookups)
	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	err = e.open(ctx)
	if err != nil {
		return err
	}

	e.mu.Lock()
	client := e.client
	e.mu.Unlock()

	if client == nil {
		return ErrClosed
	}

	ops, skipped := modelsOf(batch)
	e.noteSkipped(ctx, skipped)

	if len(ops.last) == 0 && len(ops.buckets) == 0 {
		return nil
	}

	err = e.ensureIndexes(ctx, client, names, now)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrWrite, err)
	}

	lost, err := write(ctx, client, names, ops)
	e.noteDropped(ctx, lost)

	if err != nil {
		// a collection that was dropped is made again by the upsert without its indexes: check them at the next flush
		e.forgetIndexes()

		return fmt.Errorf("%w: %w", ErrWrite, errorClass(err))
	}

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

func (e *Exporter) forgetIndexes() {
	e.mu.Lock()
	e.ensured = time.Time{}
	e.mu.Unlock()
}

// drops counts the operations that the server refused for a reason that never changes, and the code of the first.
type drops struct {
	count, code int
}

func (d *drops) add(code int) {
	if d.count == 0 {
		d.code = code
	}

	d.count++
}

// merge adds the drops of one bulk; the code stays the first one.
func (d *drops) merge(other drops) {
	if d.count == 0 {
		d.code = other.code
	}

	d.count += other.count
}

// write runs the bulk writes: the last uses first. A last use is written with $max, so that a repeat after a failure
// of the buckets changes nothing; a repeat of buckets that were applied adds their counts again (see [bulk]).
func write(ctx context.Context, database Database, names collections, ops models) (drops, error) {
	var lost drops

	err := bulk(ctx, database, names.last, ops.last, &lost)
	if err != nil {
		return lost, err
	}

	err = bulk(ctx, database, names.buckets, ops.buckets, &lost)

	return lost, err
}

// bulk runs the models as one unordered bulk write and settles the failures that name single operations (see
// [settle]): operations that failed with a duplicate key (two relays upsert the same new key at once, and the loser of
// the race gets E11000 although the document now exists) are run once more, and only those: the others were applied;
// operations that the server refuses for good are dropped and counted in lost. Any other failure, and a second
// duplicate key, is returned: then the whole flush fails, and a repeat of it counts again what was applied.
//
// A bulk whose operations were ALL refused for good (also a bulk of one operation) is not a drop but a failure: it is
// returned as [refusedAllError], so that a validator or a server that refuses everything shows as a failing exporter
// (the manager counts it, backs off and reports it) and does not discard all usage for ever with a success. The known
// bad shapes are left out before (see [holdable]), so a refusal of a lone operation has an unknown cause too. The
// refused operations are still counted in lost.
func bulk(ctx context.Context, database Database, collection string, ops []mongo.WriteModel, lost *drops) error {
	if len(ops) == 0 {
		return nil
	}

	var refused drops

	err := run(ctx, database, collection, ops, &refused)
	lost.merge(refused)

	if err != nil {
		return err
	}

	if refused.count == len(ops) {
		return refusedAllError{code: refused.code}
	}

	return nil
}

// run is the bulk write and its one repeat of the duplicate keys, see [bulk].
func run(ctx context.Context, database Database, collection string, ops []mongo.WriteModel, lost *drops) error {
	err := database.BulkWrite(ctx, collection, ops)
	if err == nil {
		return nil
	}

	again, err := settle(err, ops, lost)
	if err != nil || len(again) == 0 {
		return err
	}

	err = database.BulkWrite(ctx, collection, again)
	if err == nil {
		return nil
	}

	repeat, settleErr := settle(err, again, lost)
	if settleErr != nil {
		return settleErr
	}

	if len(repeat) > 0 {
		return fmt.Errorf("%w", err)
	}

	return nil
}

// refusedAllError is the failure of a bulk whose operations the server all refused for good; code is the first code.
type refusedAllError struct {
	code int
}

func (refusedAllError) Error() string {
	return "mongoexporter: the server refused every operation of a bulk write for good"
}

// settle sorts the failure of a bulk write. It handles it only when the failure is a list of write errors, each of
// them the answer of the server to ONE operation (no write concern error, no network error, no deadline: those say
// nothing of which operations were applied) and each of a known kind: a duplicate key (the operation is returned, to
// run again) or a permanent refusal (see [permanent]; the operation is counted in lost and left out). A write error of
// another code is returned as the error, and nothing is counted, so that the flush fails as a whole.
func settle(err error, ops []mongo.WriteModel, lost *drops) ([]mongo.WriteModel, error) {
	exc, isBulk := errors.AsType[mongo.BulkWriteException](err)
	if !isBulk || exc.WriteConcernError != nil || len(exc.WriteErrors) == 0 {
		return nil, fmt.Errorf("%w", err)
	}

	var (
		again []mongo.WriteModel
		codes []int
	)

	for _, failure := range exc.WriteErrors {
		if failure.Index < 0 || failure.Index >= len(ops) {
			return nil, fmt.Errorf("%w", err)
		}

		switch {
		case failure.Code == duplicateKey:
			again = append(again, ops[failure.Index])
		case permanent(failure.Code):
			codes = append(codes, failure.Code)
		default:
			return nil, fmt.Errorf("%w", err)
		}
	}

	for _, code := range codes {
		lost.add(code)
	}

	return again, nil
}

// permanent reports whether the server refused one operation for a reason that a repeat does not change: the document
// that the upsert would make or change cannot be stored (a validator of the collection refuses it, it is over the BSON
// size limit), or the count it would change cannot take the increment (not a number, or an overflow). The codes were
// checked against MongoDB 9, except the validator (121), which the docker test checks. The driver has no category for
// this (it knows only duplicate key, timeout and network errors), so the set is explicit; a code that is not in it
// fails the flush.
func permanent(code int) bool {
	switch code {
	case badValue, typeMismatch, validationFailed, objectTooLarge:
		return true
	default:
		return false
	}
}

// ensureIndexes creates the helper indexes at the first flush and then at most once an hour (and after a failed flush,
// see [Exporter.Export]), each with its own command. The counts do not depend on them (see [helper]). An answer of the
// server that refuses one (the operator made the index, or the user may not create indexes) is logged with the role of
// the index when it starts and when it ends, and the flush goes on; any other failure fails the flush, which the next
// flush tries again.
func (e *Exporter) ensureIndexes(ctx context.Context, database Database, names collections, now time.Time) error {
	e.mu.Lock()
	due := e.ensured.IsZero() || now.Sub(e.ensured) >= ensureEvery
	e.mu.Unlock()

	if !due {
		return nil
	}

	refused := make(map[string]error)
	list := helpers()

	for _, index := range list {
		collection := names.buckets
		if index.last {
			collection = names.last
		}

		err := database.CreateIndexes(ctx, collection, []mongo.IndexModel{index.model})
		if err == nil {
			continue
		}

		class := errorClass(err)
		if !errors.Is(class, store.ErrReplied) {
			return class
		}

		refused[index.role] = class
	}

	e.mu.Lock()
	e.ensured = now

	if e.failing == nil {
		e.failing = make(map[string]bool)
	}

	var changes []indexChange

	for _, index := range list {
		class, isRefused := refused[index.role]
		if isRefused != e.failing[index.role] {
			changes = append(changes, indexChange{role: index.role, class: class})
		}

		e.failing[index.role] = isRefused
	}
	e.mu.Unlock()

	for _, change := range changes {
		logIndex(ctx, change)
	}

	return nil
}

// indexChange is a helper index whose state changed: class is nil when it is made again.
type indexChange struct {
	class error
	role  string
}

func logIndex(ctx context.Context, change indexChange) {
	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if change.class != nil {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter could not create one of its indexes: create it with the statement of the user guide",
			slog.String("index", change.role), slogkit.Err(change.class))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter has an index again", slog.String("index", change.role))
}

// noteDropped logs when a flush first drops operations that the server refuses for good, and when the code changes
// or a flush drops none again. The record holds the count, the count since the start and the numeric code, never a
// key.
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
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter drops counts that the server refuses for good (for example a validator of the collection)",
			slog.Int("operations", lost.count),
			slog.Int("code", lost.code),
			slog.Int("total", total),
		)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter drops no counts again")
}

// noteSkipped logs when a flush first leaves out flags that MongoDB cannot hold, and when a flush has none again; a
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
			"the usage exporter leaves out flags whose flag set or key MongoDB cannot store (invalid UTF-8, or too long)",
			slog.Int("flags", skipped),
		)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter has no flags it must leave out again")
}
