// Package redis is the Redis adapter of the usage store port: it reads the keys that the relay's redis usage exporter
// writes (see package layout) with a go-redis client. It only fetches; every query decision (bucket choice, summing,
// paging arithmetic) is made by the usage client. It reads the same keys as the Valkey adapter and answers every
// query the same way, so one server can be written by either exporter and read by either adapter.
//
// The adapter never closes the client and adds no spans: the caller's client carries the instrumentation. It needs
// Redis 6.2 or later (ZMSCORE). Cost: named keys are one pipelined round trip per call (one HMGET per bucket and
// 1,000 keys); a whole flag set uses HSCAN pages of 1,000 fields, 32 buckets at a time.
//
// An error never holds the address of the server, a key name or a credential: a reply of the server is reduced to its
// code word ([ErrReplied]), any other failure of the connection to [ErrUnavailable]; the end of the context passes
// through.
package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Errors of the adapter; test them with [errors.Is].
var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("usage: nil redis client")
	// ErrUnavailable is the class of a failure that is neither a reply of the server nor the end of the context: a
	// connection that was refused, broke or timed out. It is the value of the Valkey adapter too.
	ErrUnavailable = kvstore.ErrUnavailable
	// ErrReplied is the class of an error that the server answered (NOPERM, WRONGTYPE, MOVED); the code word follows
	// in the text. It is the value of the Valkey adapter too.
	ErrReplied = kvstore.ErrReplied
	// ErrUnexpectedReply is returned for an answer that has not the shape of the command.
	ErrUnexpectedReply = kvstore.ErrUnexpectedReply
	// ErrScanMoved is returned by Scan when concurrent writes moved the sorted set under every attempt to read a page
	// at the cursor. The scan is exact or fails: no page is returned that may skip or repeat an entry. A retry may
	// succeed. It is wrapped in [ErrStore] of the usage package.
	ErrScanMoved = kvstore.ErrScanMoved
	// ErrBadResolution is returned for a granularity that is neither hour nor day.
	ErrBadResolution = kvstore.ErrBadResolution
)

// Store implements [store.Store] on a Redis client. It is safe for concurrent use.
// The cursor of Scan names the last entry of the
// previous page by (score, member), so a write between two pages moves no other entry; the first page is one
// ZRANGEBYSCORE with a LIMIT and a later page ships O(limit) members however many flags share one second. A page is
// exact or the call fails with [ErrScanMoved].
type Store struct {
	inner *kvstore.Store
}

// Counts implements [store.Store].
func (s *Store) Counts(
	ctx context.Context, flagSet string, res store.Granularity, from, until time.Time, keys []string,
) ([]store.KeySeries, error) {
	series, err := s.inner.Counts(ctx, flagSet, res, from, until, keys)
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	return series, nil
}

// LastUsed implements [store.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	last, err := s.inner.LastUsed(ctx, flagSet, keys)
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	return last, nil
}

// Scan implements [store.Store].
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	res, err := s.inner.Scan(ctx, flagSet, before, page)
	if err != nil {
		return store.KeyPage{}, fmt.Errorf("%w", err)
	}

	return res, nil
}

var _ store.Store = (*Store)(nil)

// New returns the adapter on the client for a key prefix (empty takes [layout.DefaultPrefix]). A nil client is
// [ErrNilClient]; a prefix with a brace is [layout.ErrBadPrefix].
func New(client redis.UniversalClient, prefix string) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	keys, err := layout.New(prefix)
	if err != nil {
		return nil, fmt.Errorf("usage redis adapter: %w", err)
	}

	return &Store{inner: kvstore.New(commands{client: client}, keys, "redis")}, nil
}
