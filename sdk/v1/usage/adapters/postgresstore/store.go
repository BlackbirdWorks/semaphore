// Package postgresstore is the PostgreSQL adapter of the usage store port: it reads the two tables that the relay's
// postgresql usage exporter writes, with the pool, connection or transaction of the pgx driver. It only fetches; every
// query decision (bucket choice, summing, paging arithmetic) is made by the usage client.
//
// The adapter never closes the connection and adds no spans: the caller's pool carries the instrumentation. A read
// needs the privilege SELECT on the two tables, <prefix>_buckets and <prefix>_last. Rows that are past their expiry
// are left out of every answer (PostgreSQL has no TTL: the exporter deletes them once an hour), whether or not they
// are deleted yet.
//
// Cost: counts are one statement for 1,000 named keys and one statement for a whole flag set; a page of Scan is one
// statement on the index of (flag set, last use, flag), exact, and it never fails with [store.ErrScanMoved].
//
// An error never holds the address of the server, a table name, a statement or a key name: a reply of the server is
// reduced to its SQLSTATE ([store.ErrReplied]; a missing table is the code 42P01), any other failure of the connection
// to [store.ErrUnavailable]; the end of the context passes through.
//
// Use: two lines, `store, err := postgresstore.New(pool.Query, postgresstore.WithTablePrefix("semaphore_usage"))` and
// `reader := usage.New(store)`; the prefix is optional.
package postgresstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/blackbirdworks/semaphore/internal/usagekit/sqlstate"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// DefaultTablePrefix is the table prefix of [New] for an empty one: the tables are semaphore_usage_buckets and
// semaphore_usage_last, as the exporter creates them by default.
const DefaultTablePrefix = "semaphore_usage"

// The suffixes of the two tables, after the prefix.
const (
	bucketsSuffix = "_buckets"
	lastSuffix    = "_last"
)

// keyChunk is the number of named keys of one statement.
const keyChunk = 1000

// maxName is the longest flag set or key, in bytes, that the exporter stores (it leaves out a longer one).
const maxName = 1024

// maxIdentifier is the longest name PostgreSQL keeps (NAMEDATALEN - 1), in bytes.
const maxIdentifier = 63

var (
	// ErrNilClient is returned by [New] when the query function (the Query method of the pool or connection) is nil.
	ErrNilClient = errors.New("usage: nil postgres client")
	// ErrInvalidTablePrefix is returned by [New] for a table prefix that is not a PostgreSQL name once a table suffix
	// is added.
	ErrInvalidTablePrefix = errors.New("usage: the table prefix is not a valid PostgreSQL name")
)

var _ store.Store = (*Store)(nil)

// QueryFunc is what the adapter needs of the driver: a function that runs a query and returns its rows. The method
// Query of a [*pgxpool.Pool], of a [*pgx.Conn] and of a [pgx.Tx] is one: pass it as a method value, as in
// postgresstore.New(pool.Query). The adapter closes the rows of every call.
type QueryFunc func(ctx context.Context, sql string, args ...any) (pgx.Rows, error)

type config struct {
	now     func() time.Time
	prefix  string
	timeout time.Duration
}

// Option changes how [New] builds the store.
type Option func(*config)

// Store implements [store.Store] on a [QueryFunc]. It is safe for concurrent use when the function is.
type Store struct {
	query   QueryFunc
	now     func() time.Time
	buckets string
	last    string
	timeout time.Duration
}

// WithTablePrefix sets the table prefix of the exporter: the tables read are <prefix>_buckets and <prefix>_last. The
// default is [DefaultTablePrefix]; a prefix that makes no valid table name is [ErrInvalidTablePrefix] from [New].
func WithTablePrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

// WithNow sets the clock that tells which rows have expired. It exists for tests and for replaying a past moment; the
// default is the real clock ([time.Now]). The instant is sent to the server as an argument, in UTC: the adapter never
// asks the server for its time. A nil function keeps the default.
func WithNow(now func() time.Time) Option {
	return func(c *config) {
		if now != nil {
			c.now = now
		}
	}
}

// WithReadTimeout bounds each call of the store ([store.Store.Counts], [store.Store.LastUsed], [store.Store.Scan], all
// its statements together): a read that is not over by then fails with the deadline of the context, whatever the
// server does (a table lock holds a read otherwise until the caller's context ends). Zero or less sets no bound.
func WithReadTimeout(timeout time.Duration) Option {
	return func(c *config) { c.timeout = max(timeout, 0) }
}

// New returns the adapter on the query function of the caller's pool, connection or transaction, which it never
// closes. A nil function is [ErrNilClient]; a table prefix that makes no valid table name is [ErrInvalidTablePrefix];
// both are reported here, not at the first call. The options are [WithTablePrefix], [WithNow] and [WithReadTimeout].
func New(query QueryFunc, opts ...Option) (*Store, error) {
	if query == nil {
		return nil, ErrNilClient
	}

	//nolint:forbidigo // public SDK default clock; callers can inject WithClock
	cfg := config{now: time.Now, prefix: DefaultTablePrefix}

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if cfg.prefix == "" {
		cfg.prefix = DefaultTablePrefix
	}

	buckets, last := cfg.prefix+bucketsSuffix, cfg.prefix+lastSuffix
	if !validIdentifier(buckets) || !validIdentifier(last) {
		return nil, ErrInvalidTablePrefix
	}

	return &Store{
		query:   query,
		now:     cfg.now,
		timeout: cfg.timeout,
		buckets: pgx.Identifier{buckets}.Sanitize(),
		last:    pgx.Identifier{last}.Sanitize(),
	}, nil
}

// holdable reports whether the tables can hold the name: valid UTF-8, no NUL byte and at most [maxName] bytes. Such a
// name is never in the tables (the exporter leaves it out). A NUL byte or invalid UTF-8 fails the statement (SQLSTATE
// 22021) and a long name only costs a query that finds nothing: it is answered as absent without a statement.
func holdable(name string) bool {
	return len(name) <= maxName && utf8.ValidString(name) && strings.IndexByte(name, 0) < 0
}

// validIdentifier is the check of the exporter for a table name: not empty, at most [maxIdentifier] bytes (PostgreSQL
// cuts a longer name without a word, so it would name another table), valid UTF-8 and no NUL byte. The adapter quotes
// the name as an identifier, which is what keeps any other character out of the statement. A test of the exporter
// pins that both sides accept the same prefixes.
func validIdentifier(name string) bool {
	return name != "" && len(name) <= maxIdentifier && holdable(name)
}

// instant is the clock reading, in UTC.
func (s *Store) instant() time.Time { return s.now().UTC() }

// bound limits the context of one call to the read timeout of the store, if it has one.
func (s *Store) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.timeout <= 0 {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, s.timeout)
}

// run sends one statement and calls visit with each row. The rows are closed on every exit. A failure to send or to
// read is reduced to a class; a row that visit cannot read is [store.ErrUnexpectedReply].
func (s *Store) run(ctx context.Context, sql string, args []any, visit func(pgx.Rows) error) error {
	rows, err := s.query(ctx, sql, args...)
	if err != nil {
		return reduced("send", err)
	}

	defer rows.Close()

	for rows.Next() {
		err = visit(rows)
		if err != nil {
			return store.ErrUnexpectedReply
		}
	}

	err = rows.Err()
	if err != nil {
		return reduced("read", err)
	}

	return nil
}

// reduced is the class of the error of the driver, as the exporter reduces it.
func reduced(step string, err error) error {
	return fmt.Errorf("%s: %w", step, sqlstate.Reduce(err))
}

func wrap(op string, err error) error {
	return fmt.Errorf("usage postgresstore adapter: %s: %w", op, err)
}
