// Package dynamodbstore is the DynamoDB adapter of the usage store port: it reads the table that the relay's dynamodb
// usage exporter writes, through the two calls Query and BatchGetItem of a DynamoDB client ([*dynamodb.Client] of the
// AWS SDK for Go v2 is one). It only fetches; every query decision (bucket choice, summing, paging arithmetic) is made
// by the usage client.
//
// The adapter never closes the client and adds no spans: the caller's client carries the instrumentation. A read needs
// the actions dynamodb:Query and dynamodb:BatchGetItem on the table, and dynamodb:Query alone on its index
// "last-index".
//
// A read for a flag set or a flag key that can never be stored (a flag key of more than 1,003 bytes, an empty one, or
// one that is not valid UTF-8) is answered as absent, without a call.
//
// Expiry is exact at the time of the read. DynamoDB removes items whose "exp" has passed up to days late, so every
// read leaves them out by the clock of the adapter ([WithNow]): a Query carries the filter that "exp" is absent or in
// the future, and a BatchGetItem, which has no filter, is checked here. An item without "exp" (a last use with a
// retention of 0) never expires.
//
// Consistency: the counters and the last uses of named flags are read from the table with strongly consistent reads (a
// read unit is 4 KB for a strongly consistent read, twice the price of an eventually consistent one). Scan reads the
// global secondary index "last-index", and an index can only be read eventually consistent: a flag that was used a
// moment ago can still be listed as unused with its older last use, and a page can show a last use that the table has
// already moved forward. The entry that Scan returns is always one whole index entry (its time and its flag key
// agree); the table is not read again to check it, because that check would race with the next write just the same.
// The pages of one scan never repeat or skip an entry that did not change; the cursor is a position, not a rank.
//
// Layout: the counters of a bucket are in 256 partitions, "u3#<h|d>#<bucket>#<flag set>#<shard>", the shard being a
// stable hash of the flag key (see [dynamoschema.Shard]). An item is the totals of one WRITER (a relay instance) for
// the flags of that shard, in a map (attribute "c"); a writer with very many flags in one shard has further items,
// which the reader treats like any other. The count of a flag in a bucket is the sum over the items of its shard
// partition, plus the shared item of earlier versions ("u1#...", written by ADD, read until it expires). A last use is
// one shared item for each flag.
//
// Roll-up: [Roller.RollUp] folds closed buckets into one item for each shard of the bucket ("u4#<h|d>#<bucket>#<flag
// set>", sort key the two hexadecimal digits of the shard): the attribute "c" maps each flag of the shard to its
// total in the bucket, "pass", "at" and "gen" (a token of the write) say which write made it, "exp" when it expires.
// A shard whose map would pass the size budget of the packed items ([dynamoschema.MaxItemBytes]) is cut into parts
// ("<shard>#<n>"), each with "parts", the number of parts of that write. One item is a whole answer for its shard as
// of its fold, so a global table, which replicates items one by one in any order, can never show a reader a part of
// an answer: a reader uses a shard item only when it is there and, for a split shard, when every part of one write
// is (the same "gen"). A flag that the item does not list is zero. A shard whose item is missing or incomplete is
// read from its packed items (named: for the flags asked for; whole set: every flag of that shard), so a partly
// replicated fold costs a few more reads and never gives a wrong number. No read looks at the marker ("!", the
// bookkeeping of the relays that fold: the pass, final, confirmed, the time of its write). A bucket is read from its
// aggregates only when it is past the first pass ([dynamoschema.FirstPassAt]); a younger one is read from the packed
// items, so a read never depends on the roll-up having run. The fold is a pure function of the packed items and of
// what is stored: each flag takes the greater of the sum of the packed items (plus the shared item of earlier
// versions) and the stored number (a sum never goes down: packed items expire and a replica may lag), a flag that is
// stored and no longer computable stays, nothing is deleted and a shard whose map did not change is not written
// again. Two cases remain, and nothing more: between passes a shard item lacks the counts that were written after
// its fold (they are back at the next pass); and when a shard gets its first item, a reader that was on the packed
// path can see a number drop by the late records written between the fold's read and that moment, and a flag that
// only late records counted reads zero, until the next pass.
//
// Cost: counts are, for each bucket, one Query of the shard partition of a flag for all its named flags of that shard
// (the Query projects only the entries of those flags where there are at most 16 of them: that cuts the bytes that
// come back, not the read units, which bill the size of the items read), and one BatchGetItem for the shared items of
// earlier versions; or, for a whole flag set, one Query for each of the 256 shard partitions (each pages through every
// writer in it) and one for the shared partition of earlier versions. At most 32 calls run at once.
// A whole-set read of a long window is many calls (a week of hourly buckets is about 43,000): it ends at the read
// timeout of the connection, and then fails as a whole. LastUsed is one
// BatchGetItem for 100 keys or one Query; a page of Scan is one Query on the index, more only when the filter or a
// foreign item takes up the page (see [Store.Scan]). Counts takes any period, like the other adapters (the usage
// client clamps it to its bucket limit first): a direct caller that asks for a very long period or many keys allocates
// all of its buckets and key items before the first call.
//
// An item that the exporter could not have written is skipped by every read (Counts, LastUsed and Scan alike), with no
// error and no trace: an attribute of another type, a count or use time that is not a whole number of 64 bits (a
// number with a fraction or an exponent is read when it is whole: "1.0" and "1E+3" are), a negative count or use time,
// a flag key that is not storable, a "gpk" or "gsk" that does not agree with the key and the use time. The rest of the
// answer is read, so one stray item never makes the usage unreadable.
//
// An error never holds the address of the service, a table, a key or a flag name: an answer of the service is reduced
// to its error code ([store.ErrReplied]; AccessDeniedException is the usual one), a call that failed to reach it to
// [store.ErrUnavailable]; the end of the context passes through.
//
// Use: two lines, `store, err := dynamodbstore.New(client, dynamodbstore.WithTable("semaphore_usage"))` and
// `reader := usage.New(store)`; the table is optional.
package dynamodbstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// DefaultTable is the table of [New] for an empty name: the one that the exporter writes by default.
const DefaultTable = dynamoschema.DefaultTable

// The bounds of a table name of DynamoDB.
const (
	minTableName = 3
	maxTableName = 255
)

var (
	// ErrNilClient is returned by [New] when the client is nil.
	ErrNilClient = errors.New("usage: nil dynamodb client")
	// ErrInvalidTable is returned by [New] for a table name that DynamoDB does not accept: 3 to 255 characters of A-Z,
	// a-z, 0-9, _, - and dot.
	ErrInvalidTable = errors.New("usage: the table name is not 3 to 255 characters of A-Z, a-z, 0-9, _, - and dot")
)

// Client is what the adapter needs of the DynamoDB client: two calls. [*dynamodb.Client] is one; a test passes a fake.
type Client interface {
	Query(
		ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.QueryOutput, error)
	BatchGetItem(
		ctx context.Context, params *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
}

var _ Client = (*dynamodb.Client)(nil)

type config struct {
	now            func() time.Time
	table          string
	timeout        time.Duration
	requestTimeout time.Duration
}

// Option changes how [New] builds the store.
type Option func(*config)

// WithTable sets the table of the exporter (the default is [DefaultTable]); a name that DynamoDB does not accept is
// [ErrInvalidTable] from [New] and [NewRoller].
func WithTable(table string) Option { return func(c *config) { c.table = table } }

// WithNow sets the clock that tells which items have expired; the default is [time.Now]. A nil function keeps the
// default.
func WithNow(now func() time.Time) Option {
	return func(c *config) {
		if now != nil {
			c.now = now
		}
	}
}

// WithReadTimeout bounds each call of the store ([store.Store.Counts], [store.Store.LastUsed], [store.Store.Scan], all
// its queries and rounds together): a read that is not over by then fails with the deadline of the context, whatever
// the service does (a stalled service holds a read otherwise until the caller's context ends). Zero or less sets no
// bound.
func WithReadTimeout(timeout time.Duration) Option {
	return func(c *config) { c.timeout = max(timeout, 0) }
}

// WithRequestTimeout is for [NewRoller]: each call of the roller to DynamoDB (one Query, one BatchGetItem, one
// BatchWriteItem or one UpdateItem, with the retries of the client) gets this deadline of its own, while the fold as a
// whole stays unbounded (a big fold is a few hundred calls). Without it a call whose response stalls after the headers
// holds the caller until its context ends. Zero or less sets no bound; [New] ignores it.
func WithRequestTimeout(timeout time.Duration) Option {
	return func(c *config) { c.requestTimeout = max(timeout, 0) }
}

// Store implements [store.Store] on a [Client]. It is safe for concurrent use when the client is.
type Store struct {
	client  Client
	now     func() time.Time
	table   string
	timeout time.Duration
}

var _ store.Store = (*Store)(nil)

// New returns the adapter on the caller's DynamoDB client, which it never closes. A nil client is [ErrNilClient]; a
// table name that DynamoDB does not accept is [ErrInvalidTable]; both are reported here, not at the first call. The
// options are [WithTable], [WithNow] and [WithReadTimeout].
func New(client Client, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	cfg := config{now: time.Now, table: DefaultTable}

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if cfg.table == "" {
		cfg.table = DefaultTable
	}

	if !validTable(cfg.table) {
		return nil, ErrInvalidTable
	}

	return &Store{client: client, now: cfg.now, timeout: cfg.timeout, table: cfg.table}, nil
}

func validTable(name string) bool {
	if len(name) < minTableName || len(name) > maxTableName {
		return false
	}

	for _, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9'
		if !letter && char != '_' && char != '-' && char != '.' {
			return false
		}
	}

	return true
}

// bound limits the context of one call to the read timeout of the store, if it has one.
func (s *Store) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.timeout <= 0 {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, s.timeout)
}

// instant is the clock reading in whole Unix seconds: an item is live while its "exp" is after it.
func (s *Store) instant() int64 { return s.now().UTC().Unix() }

func wrap(op string, err error) error {
	return fmt.Errorf("usage dynamodbstore adapter: %s: %w", op, err)
}

// reduced is the class of the error of the client.
func reduced(err error) error { return fmt.Errorf("%w", dynamoschema.Reduce(err)) }
