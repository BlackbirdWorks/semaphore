// Package redisstore is the Redis adapter of the usage store port: it reads the keys that the relay's redis usage
// exporter writes with a go-redis client. It only fetches; every query decision (bucket choice,
// summing, paging arithmetic) is made by the usage client. It reads the same keys as the Valkey adapter and answers
// every query the same way, so one server can be written by either exporter and read by either adapter.
//
// The adapter never closes the client and adds no spans: the caller's client carries the instrumentation. It needs
// Redis 6.2 or later (ZMSCORE). Cost: named keys are one pipelined round trip per call (one HMGET per bucket and
// 1,000 keys); a whole flag set uses HSCAN pages of 1,000 fields, 32 buckets at a time.
//
// Use: two lines, `store, err := redisstore.New(client, redisstore.WithKeyPrefix("semaphore:usage"))` and
// `reader := usage.New(store)`; the prefix is optional.
//
// An error never holds the address of the server, a key name or a credential: a reply of the server is reduced to its
// code word ([store.ErrReplied]), any other failure of the connection to [store.ErrUnavailable]; the end of the
// context passes through.
package redisstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// DefaultKeyPrefix is the key prefix of [New] for an empty one: the keys of the exporter's default.
const DefaultKeyPrefix = layout.DefaultPrefix

// Errors of the adapter; test them with [errors.Is]. The classes of a failure of a call are [store.ErrUnavailable],
// [store.ErrReplied], [store.ErrUnexpectedReply] and [store.ErrScanMoved].
var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("usage: nil redis client")
	// ErrInvalidKeyPrefix is returned by [New] for a key prefix with a brace.
	ErrInvalidKeyPrefix = layout.ErrInvalidKeyPrefix
)

// Store implements [store.Store] on a Redis client. It is safe for concurrent use.
//
// The cursor of Scan names the last entry of the previous page by (score, member), so a write between two pages moves
// no other entry; the first page is one ZRANGEBYSCORE with a LIMIT and a later page ships O(limit) members however many
// flags share one second. A page is exact or the call fails with [store.ErrScanMoved].
type Store struct {
	inner *kvstore.Store
}

// New returns the adapter on the caller's client, which it never closes. A nil client is [ErrNilClient]; a prefix
// with a brace is [ErrInvalidKeyPrefix]; both are reported here, not at the first call. The options are
// [WithKeyPrefix] and [WithReadTimeout].
func New(client redis.UniversalClient, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	var cfg config

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	keys, err := layout.New(cfg.prefix)
	if err != nil {
		return nil, fmt.Errorf("usage redis adapter: %w", err)
	}

	return &Store{inner: kvstore.New(commands{client: client}, keys, "redis", cfg.timeout)}, nil
}

// Counts implements [store.Store].
func (s *Store) Counts(
	ctx context.Context, flagSet string, res store.Granularity, from, until time.Time, keys []string,
) ([]store.KeySeries, error) {
	series, err := s.inner.Counts(ctx, flagSet, res, from, until, keys)
	if err != nil {
		return nil, fmt.Errorf("counts: %w", err)
	}

	return series, nil
}

// LastUsed implements [store.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	last, err := s.inner.LastUsed(ctx, flagSet, keys)
	if err != nil {
		return nil, fmt.Errorf("last used: %w", err)
	}

	return last, nil
}

// Scan implements [store.Store].
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	res, err := s.inner.Scan(ctx, flagSet, before, page)
	if err != nil {
		return store.KeyPage{}, fmt.Errorf("scan: %w", err)
	}

	return res, nil
}

var _ store.Store = (*Store)(nil)

// Option changes how [New] builds the store.
type Option func(*config)

type config struct {
	prefix  string
	timeout time.Duration
}

// WithKeyPrefix sets the key prefix of the keys to read; it must be the prefix of the exporter (the default is
// [DefaultKeyPrefix]). A prefix with a brace is [ErrInvalidKeyPrefix] from [New].
func WithKeyPrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

// WithReadTimeout bounds each call of the store ([store.Store.Counts], [store.Store.LastUsed], [store.Store.Scan], all
// its round trips together): a read that is not over by then fails with the deadline of the context. A server that
// accepts the connection and stops answering holds a read otherwise until the caller's context ends. Zero or less sets
// no bound.
//
// go-redis applies the deadline of a context to a read from the socket only when the client was made with
// ContextTimeoutEnabled set to true; the client of the relay is. A client without it ends a read blocked in the socket
// at its own ReadTimeout (3 seconds by default; the error then is the deadline of the context when the bound has run
// out by that time) and, with a ReadTimeout of -1, not at all. Make the client with ContextTimeoutEnabled when this
// option is to bound the reads.
func WithReadTimeout(timeout time.Duration) Option {
	return func(c *config) { c.timeout = max(timeout, 0) }
}

