// Package mongostore is the MongoDB adapter of the usage store port: it reads the two collections that the relay's
// mongodb usage exporter writes, through the Find of a collection of the MongoDB driver (v2). It only fetches; every
// query decision (bucket choice, summing, paging arithmetic) is made by the usage client.
//
// The adapter never closes the client and adds no spans: the caller's client carries the instrumentation. A read needs
// the privilege find on the two collections, <prefix>_buckets and <prefix>_last. Documents that are past their expiry
// are left out of every answer (the time to live monitor of the server lags by up to a minute, and the exporter's
// helper index may be missing), whether or not they are deleted yet; a document without an expiry never expires.
//
// Cost: counts are one query for 1,000 named keys and one query for a whole flag set; a page of Scan is one query on
// the "scan" helper index (flag set, last use, flag) that the exporter makes, exact, and it never fails with
// [store.ErrScanMoved]. Without the helper indexes every read is still right, but scans the collection.
//
// A document that the exporter could not have written is skipped by every read (Counts, LastUsed and Scan alike), with
// no error and no trace: a count or use time that is not a whole number (an integer of 64 or 32 bits, or a double
// that is finite, whole and within 2^53, is read), a negative count or use time, an _id that is not a document of
// exactly the exporter's key fields in the exporter's order (MongoDB takes the same fields in another order for
// another key, so it would count twice beside the exporter's own document), a name that is not valid UTF-8 or is over
// 1,024 bytes, an expiry that is not a scalar date (an array that holds one is no date), a use time that is an array, a
// text or another type, or a double above 2^53 (a scan leaves these out in the query). The rest of the answer is read,
// so one stray document never makes the usage unreadable. A read for a name that is never stored is answered as absent
// without a query. A scan asks the server for the exporter's _id shape only (exactly the fields of the key, in order,
// with the flag set, and a use time that is a number a read takes), so a document of another shape never shares the
// position of a valid entry
// and a page cannot step over one; the documents that have the shape and cannot be kept (a name that is not stored) are
// skipped in rounds that grow, so a long run of them costs a few queries (18 for ten thousand at a page of one), not
// one for each entry of the page.
//
// An error never holds the address of the server, a database, a collection, a filter or a key name: a reply of the
// server is reduced to its numeric error code ([store.ErrReplied]; 13 is Unauthorized), a server that cannot be
// selected and every other failure of the connection to [store.ErrUnavailable]; the end of the context passes through.
//
// Use: two lines, `store, err := mongostore.New(mongostore.DatabaseFind(db))` and `reader := usage.New(store)`; the
// exporter's prefix is optional ([WithKeyPrefix]).
package mongostore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/usagekit/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// DefaultKeyPrefix is the key prefix of [New] for an empty one: the collections are semaphore_usage_buckets and
// semaphore_usage_last, as the exporter creates them by default.
const DefaultKeyPrefix = mongoschema.DefaultPrefix

// opGreater is the operator of the paging bounds.
const opGreater = "$gt"

// The operators of the bounds and of the conjunction that the filters name more than twice.
const (
	opGte = "$gte"
	opLt  = "$lt"
	opAnd = "$and"
)

// keyChunk is the number of named keys of one query.
const keyChunk = 1000

// closeTimeout bounds the close of a cursor, which runs when the context of the call has ended.
const closeTimeout = 5 * time.Second

var (
	// ErrNilClient is returned by [New] when the find function is nil.
	ErrNilClient = errors.New("usage: nil mongodb client")
	// ErrInvalidKeyPrefix is returned by [New] for a key prefix that is not 1 to 183 characters of [A-Za-z0-9_].
	ErrInvalidKeyPrefix = errors.New("usage: the key prefix is not 1 to 183 characters of A-Z, a-z, 0-9 and _")
)

var _ store.Store = (*Store)(nil)

// FindFunc is what the adapter needs of the driver: a function that runs a find on the named collection and returns
// its cursor. [DatabaseFind] makes one of a database; a test passes a function that answers with
// [mongo.NewCursorFromDocuments]. The adapter closes the cursor of every call.
type FindFunc func(
	ctx context.Context, collection string, filter bson.D, opts *options.FindOptionsBuilder,
) (*mongo.Cursor, error)

type config struct {
	now     func() time.Time
	prefix  string
	timeout time.Duration
}

// Option changes how [New] builds the store.
type Option func(*config)

// Store implements [store.Store] on a [FindFunc]. It is safe for concurrent use when the function is.
type Store struct {
	find    FindFunc
	now     func() time.Time
	buckets string
	last    string
	timeout time.Duration
}

// DatabaseFind is the [FindFunc] of a database of the driver, for [New]. A nil database gives a nil function.
func DatabaseFind(database *mongo.Database) FindFunc {
	if database == nil {
		return nil
	}

	return func(
		ctx context.Context, collection string, filter bson.D, opts *options.FindOptionsBuilder,
	) (*mongo.Cursor, error) {
		return database.Collection(collection).Find(ctx, filter, opts)
	}
}

// WithKeyPrefix sets the key prefix of the exporter: the collections read are <prefix>_buckets and <prefix>_last. The
// default is [DefaultKeyPrefix]; a prefix that makes no valid collection name is [ErrInvalidKeyPrefix] from [New].
func WithKeyPrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

// WithNow sets the clock that tells which documents have expired. It exists for tests and for replaying a past
// moment; the default is the real clock ([time.Now]). The instant is sent to the server as a date in UTC: the adapter
// never asks the server for its time. A nil function keeps the default.
func WithNow(now func() time.Time) Option {
	return func(c *config) {
		if now != nil {
			c.now = now
		}
	}
}

// WithReadTimeout bounds each call of the store ([store.Store.Counts], [store.Store.LastUsed], [store.Store.Scan], all
// its queries and rounds together): a read that is not over by then fails with the deadline of the context, whatever
// the server does (a lock or a stalled server holds a read otherwise until the caller's context ends). Zero or less
// sets no bound.
func WithReadTimeout(timeout time.Duration) Option {
	return func(c *config) { c.timeout = max(timeout, 0) }
}

// New returns the adapter on the find function of the caller's database, which it never closes. A nil function is
// [ErrNilClient]; a key prefix that makes no valid collection name is [ErrInvalidKeyPrefix]; both are reported here,
// not at the first call. The options are [WithKeyPrefix], [WithNow] and [WithReadTimeout].
func New(find FindFunc, opts ...Option) (*Store, error) {
	if find == nil {
		return nil, ErrNilClient
	}

	//nolint:forbidigo // public SDK default clock; callers can inject WithClock
	cfg := config{now: time.Now}

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	names, ok := mongoschema.CollectionsOf(cfg.prefix)
	if !ok {
		return nil, ErrInvalidKeyPrefix
	}

	return &Store{
		find:    find,
		now:     cfg.now,
		timeout: cfg.timeout,
		buckets: names.Buckets,
		last:    names.Last,
	}, nil
}

// bound limits the context of one call to the read timeout of the store, if it has one.
func (s *Store) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.timeout <= 0 {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, s.timeout)
}

// instant is the clock reading, in UTC.
func (s *Store) instant() time.Time { return s.now().UTC() }

// notExpired is the filter on the expiry: a document without one never expires, the others expire at their date. The
// date is a scalar date: a field that is an array matches the comparison through its elements, and the projection
// drops the field, so a document with a future date inside an array would pass as a live one. The type check is a
// residual condition: the bounds on the other fields still drive the index.
func (s *Store) notExpired() bson.D {
	return bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: mongoschema.FieldExp, Value: bson.D{{Key: "$exists", Value: false}}}},
		bson.D{{Key: opAnd, Value: bson.A{
			bson.D{{Key: mongoschema.FieldExp, Value: bson.D{{Key: opGreater, Value: s.instant()}}}},
			bson.D{{Key: "$expr", Value: bson.D{{Key: opEqual, Value: bson.A{
				bson.D{{Key: opType, Value: "$" + mongoschema.FieldExp}}, "date",
			}}}}},
		}}},
	}}}
}

// run sends one find and calls decode with each document. The cursor is closed on every exit. A failure to send or to
// read is reduced to a class; a document that decode cannot read is [store.ErrUnexpectedReply].
func (s *Store) run(
	ctx context.Context, collection string, filter bson.D, opts *options.FindOptionsBuilder,
	decode func(*mongo.Cursor) error,
) error {
	cursor, err := s.find(ctx, collection, filter, opts)
	if err != nil {
		return reduced("send", err)
	}

	if cursor == nil {
		return store.ErrUnexpectedReply
	}

	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer cancel()

		//nolint:errcheck // best-effort cursor/stream close on return
		_ = cursor.Close(closeCtx)
	}()

	for cursor.Next(ctx) {
		err = decode(cursor)
		if err != nil {
			return store.ErrUnexpectedReply
		}
	}

	err = cursor.Err()
	if err != nil {
		return reduced("read", err)
	}

	return nil
}

// reduced is the class of the error of the driver, as the exporter reduces it.
func reduced(step string, err error) error {
	return fmt.Errorf("%s: %w", step, mongoschema.Reduce(err))
}

func wrap(op string, err error) error {
	return fmt.Errorf("usage mongostore adapter: %s: %w", op, err)
}
