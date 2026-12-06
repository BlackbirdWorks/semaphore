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
)

// duplicateKey is the error code of a unique index that refused a document (E11000).
const duplicateKey = 11000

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
	// KeyPrefix is the start of the two collection names; empty means [DefaultKeyPrefix].
	KeyPrefix string
	// Timeout bounds the database calls of one flush, the check of the indexes included. Zero means
	// [storekit.DefaultCloudRequestTimeout].
	Timeout           time.Duration
	HourlyRetention   time.Duration
	DailyRetention    time.Duration
	LastUsedRetention time.Duration
	mu                sync.Mutex
	closed            bool
	skipping          bool
	indexFailing      bool
}

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// Close closes the client, if one was made. Exports after it fail with [ErrClosed].
func (e *Exporter) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.closed = true

	client := e.client
	e.client = nil

	if client != nil {
		client.Close()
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

	e.mu.Lock()
	err = e.open()
	client := e.client
	e.mu.Unlock()

	if err != nil {
		return err
	}

	ops, skipped := modelsOf(batch)
	e.noteSkipped(ctx, skipped)

	if len(ops.last) == 0 && len(ops.buckets) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	err = e.ensureIndexes(ctx, client, names, now)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrWrite, err)
	}

	err = write(ctx, client, names, ops)
	if err != nil {
		// a collection that was dropped is made again by the upsert without its indexes: check them at the next flush
		e.forgetIndexes()

		return fmt.Errorf("%w: %w", ErrWrite, errorClass(err))
	}

	return nil
}

// open makes the client when there is none; the caller holds the lock.
func (e *Exporter) open() error {
	if e.closed {
		return ErrClosed
	}

	if e.client != nil {
		return nil
	}

	client, err := e.Dial()
	if err != nil {
		// the error of the dial may quote the connection string: only its class is kept
		return fmt.Errorf("mongoexporter: connect: %w", errorClass(err))
	}

	e.client = client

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

// write runs the bulk writes: the last uses first. A last use is written with $max, so that a repeat after a failure
// of the buckets changes nothing; a repeat of buckets that were applied adds their counts again.
func write(ctx context.Context, database Database, names collections, ops models) error {
	err := bulk(ctx, database, names.last, ops.last)
	if err != nil {
		return err
	}

	return bulk(ctx, database, names.buckets, ops.buckets)
}

// bulk runs the models as one bulk write. When the only failures are duplicate keys (two relays upsert the same new
// key at once, and the loser of the race gets E11000 although the document now exists) the operations that failed are
// run once more, and only those: the others were applied. A second failure is returned.
func bulk(ctx context.Context, database Database, collection string, ops []mongo.WriteModel) error {
	if len(ops) == 0 {
		return nil
	}

	err := database.BulkWrite(ctx, collection, ops)
	if err == nil {
		return nil
	}

	failed, ok := duplicates(err, ops)
	if !ok {
		return fmt.Errorf("%w", err)
	}

	err = database.BulkWrite(ctx, collection, failed)
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

// duplicates returns the operations that failed, when every failure is a duplicate key error of a write (no write
// concern error, no other code).
func duplicates(err error, ops []mongo.WriteModel) ([]mongo.WriteModel, bool) {
	exc, isBulk := errors.AsType[mongo.BulkWriteException](err)
	if !isBulk || exc.WriteConcernError != nil || len(exc.WriteErrors) == 0 {
		return nil, false
	}

	failed := make([]mongo.WriteModel, 0, len(exc.WriteErrors))

	for _, we := range exc.WriteErrors {
		if we.Code != duplicateKey || we.Index < 0 || we.Index >= len(ops) {
			return nil, false
		}

		failed = append(failed, ops[we.Index])
	}

	return failed, true
}

// ensureIndexes creates the indexes at the first flush and then at most once an hour (and after a failed flush, see
// [Exporter.Export]). An answer of the server that refuses them (the user may not create indexes, because the operator
// did) is logged when it starts and when it ends, and the flush goes on; any other failure fails the flush, which the
// next flush tries again.
func (e *Exporter) ensureIndexes(ctx context.Context, database Database, names collections, now time.Time) error {
	e.mu.Lock()
	due := e.ensured.IsZero() || now.Sub(e.ensured) >= ensureEvery
	e.mu.Unlock()

	if !due {
		return nil
	}

	err := database.CreateIndexes(ctx, names.buckets, bucketIndexes())
	if err == nil {
		err = database.CreateIndexes(ctx, names.last, lastIndexes())
	}

	class := errorClass(err)
	if err != nil && !errors.Is(class, store.ErrReplied) {
		return class
	}

	e.mu.Lock()
	e.ensured = now
	changed := (err != nil) != e.indexFailing
	e.indexFailing = err != nil
	e.mu.Unlock()

	if changed {
		logIndexes(ctx, err, class)
	}

	return nil
}

func logIndexes(ctx context.Context, err, class error) {
	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if err != nil {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter could not create its indexes: create them with the statements of the user guide",
			slogkit.Err(class))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter has its indexes again")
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
			"the usage exporter leaves out flags whose flag set or key MongoDB cannot store (invalid UTF-8)",
			slog.Int("flags", skipped),
		)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter has no flags it must leave out again")
}
