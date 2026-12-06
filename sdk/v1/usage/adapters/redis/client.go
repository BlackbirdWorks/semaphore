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
	// connection that was refused, broke or timed out.
	ErrUnavailable = errors.New("usage: redis store unavailable")
	// ErrReplied is the class of an error that the server answered (NOPERM, WRONGTYPE, MOVED); the code word follows
	// in the text.
	ErrReplied = errors.New("usage: redis store replied")
	// ErrUnexpectedReply is returned for an answer that has not the shape of the command.
	ErrUnexpectedReply = kvstore.ErrUnexpectedReply
	// ErrScanMoved is returned by Scan when concurrent writes moved the sorted set under every attempt to read a page
	// at the cursor. The scan is exact or fails: no page is returned that may skip or repeat an entry. A retry may
	// succeed. It is wrapped in [ErrStore] of the usage package.
	ErrScanMoved = kvstore.ErrScanMoved
	// ErrBadResolution is returned for a granularity that is neither hour nor day.
	ErrBadResolution = kvstore.ErrBadResolution
)

// Client is a go-redis client whose Close has no result and that can be pinged with the error classes of the adapter. A
// caller that dials with a time limit (a dial that has no context) needs that shape.
type Client struct{ redis.UniversalClient }

// Close closes the client; the error of a close is of no use to a caller that is done with the client.
func (c Client) Close() { _ = c.UniversalClient.Close() }

// Ping asks the server for an answer within ctx. A client does not connect when it is made, so this is how a caller
// learns that the server is down. The error is reduced to a class: it holds no address.
func (c Client) Ping(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("usage redis adapter: ping: %w", err)
	}

	err = c.UniversalClient.Ping(ctx).Err()
	if err != nil {
		return fmt.Errorf("usage redis adapter: ping: %w", reduce(ctx, err))
	}

	return nil
}

// Store implements [store.Store] on a Redis client. It is safe for concurrent use.
type Store struct {
	shared *kvstore.Store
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

	return &Store{shared: kvstore.New(commands{client: client}, keys, "redis")}, nil
}

// Counts implements [store.Store].
func (r *Store) Counts(
	ctx context.Context, flagSet string, res store.Granularity, from, until time.Time, keys []string,
) ([]store.KeySeries, error) {
	return r.shared.Counts(ctx, flagSet, res, from, until, keys)
}

// LastUsed implements [store.Store].
func (r *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	return r.shared.LastUsed(ctx, flagSet, keys)
}

// Scan implements [store.Store]. The cursor names the last entry of the previous page by (score, member), so a write
// between two pages moves no other entry. The first page is one ZRANGEBYSCORE with a LIMIT; a later page ships
// O(limit) members however many flags share one second. A page is exact or the call fails with [ErrScanMoved].
func (r *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	return r.shared.Scan(ctx, flagSet, before, page)
}
