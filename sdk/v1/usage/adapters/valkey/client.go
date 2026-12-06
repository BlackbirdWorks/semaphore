// Package valkey is the Valkey adapter of the usage store port: it reads the keys that the relay's valkey usage
// exporter writes (see package layout) with a pipelined valkey-go client. It only fetches; every query decision
// (bucket choice, summing, paging arithmetic) is made by the usage client.
//
// The adapter never closes the client and adds no spans: the caller's client carries the instrumentation. Cost: named
// keys are one pipelined round trip per call (one HMGET per bucket and 1,000 keys); a whole flag set uses HSCAN pages
// of 1,000 fields, 32 buckets at a time.
package valkey

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Errors of the adapter; test them with [errors.Is].
var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("usage: nil valkey client")
	// ErrUnexpectedReply is returned for an answer that has not the shape of the command.
	ErrUnexpectedReply = kvstore.ErrUnexpectedReply
	// ErrScanMoved is returned by Scan when concurrent writes moved the sorted set under every attempt to read a page
	// at the cursor. The scan is exact or fails: no page is returned that may skip or repeat an entry. A retry may
	// succeed. It is wrapped in [ErrStore] of the usage package.
	ErrScanMoved = kvstore.ErrScanMoved
	// ErrBadResolution is returned for a granularity that is neither hour nor day.
	ErrBadResolution = kvstore.ErrBadResolution
)

// Store implements [store.Store] on a Valkey client. It is safe for concurrent use.
type Store struct {
	shared *kvstore.Store
}

var _ store.Store = (*Store)(nil)

// New returns the adapter on the client for a key prefix (empty takes [layout.DefaultPrefix]). A nil client is
// [ErrNilClient]; a prefix with a brace is [layout.ErrBadPrefix].
func New(client valkey.Client, prefix string) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	keys, err := layout.New(prefix)
	if err != nil {
		return nil, fmt.Errorf("usage valkey adapter: %w", err)
	}

	return &Store{shared: kvstore.New(commands{client: client}, keys, "valkey")}, nil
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
