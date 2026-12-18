// Package valkeystore is the store adapter of the segment writer over a valkey-go client that the caller owns: a
// single node, a sentinel set or a cluster. The writer never closes the client. Give it a client that is instrumented
// (the valkeyotel package of valkey-go) and every command is a client span.
package valkeystore

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/internal/storecore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("segments: nil valkey client")
)

// lookupBatch is how many ids one lookup command carries.
const lookupBatch = 1000

// Store is a [store.Store] over a valkey-go client.
type Store struct {
	core *storecore.Store
}

var _ store.Store = (*Store)(nil)

// New returns a store over the client.
func New(client valkey.Client) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	return &Store{core: storecore.New(&backend{Store: valkeyadmin.New(client), client: client})}, nil
}

// backend is the admin store of the client and the two plain commands of the core.
type backend struct {
	*valkeyadmin.Store

	client valkey.Client
}

// Lookup implements [storecore.Backend]: SMISMEMBER for a set, EXISTS for each member key, in one pipeline.
func (b *backend) Lookup(ctx context.Context, key string, ids []string, keysLayout bool) ([]bool, error) {
	var cmds valkey.Commands

	for batch := range slices.Chunk(ids, lookupBatch) {
		if !keysLayout {
			cmds = append(cmds, b.client.B().Smismember().Key(key).Member(batch...).Build())

			continue
		}

		for _, id := range batch {
			cmds = append(cmds, b.client.B().Exists().Key(key+id).Build())
		}
	}

	return answers(b.client.DoMulti(ctx, cmds...), keysLayout, len(ids))
}

// answers reads the replies of a lookup: one integer for each EXISTS, or a list of flags for each SMISMEMBER.
func answers(replies []valkey.ValkeyResult, keys bool, want int) ([]bool, error) {
	out := make([]bool, 0, want)

	for _, res := range replies {
		if keys {
			n, err := res.AsInt64()
			if err != nil {
				return nil, storeErr("EXISTS", err)
			}

			out = append(out, n > 0)

			continue
		}

		flags, err := res.AsIntSlice()
		if err != nil {
			return nil, storeErr("SMISMEMBER", err)
		}

		for _, flag := range flags {
			out = append(out, flag > 0)
		}
	}

	return out, nil
}

// storeErr classes an error of a store command (see [segmentadmin.StoreErr]); the text is the one of the class.
func storeErr(command string, err error) error {
	return fmt.Errorf("valkey store: %w", segmentadmin.StoreErr(command, err))
}

// Put implements [storecore.Backend]: SADD or SREM of the ids.
func (b *backend) Put(ctx context.Context, key string, ids []string, remove bool) (int64, error) {
	cmd := b.client.B().Sadd().Key(key).Member(ids...).Build()
	if remove {
		cmd = b.client.B().Srem().Key(key).Member(ids...).Build()
	}

	changed, err := b.client.Do(ctx, cmd).AsInt64()
	if err != nil {
		if remove {
			return 0, storeErr("SREM", err)
		}

		return 0, storeErr("SADD", err)
	}

	return changed, nil
}

// Lock implements [store.Store].
func (s *Store) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	a, err := s.core.Lock(ctx, ref, token, ttl)

	return a, same(err)
}

// Renew implements [store.Store]: the script pushes the life of the lock key only while the key holds the token.
func (s *Store) Renew(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) error {
	return same(s.core.Renew(ctx, ref, token, ttl))
}

// Unlock implements [store.Store].
func (s *Store) Unlock(ctx context.Context, ref *store.Ref, token string) error {
	return same(s.core.Unlock(ctx, ref, token))
}

// Scan implements [store.Store]: SSCAN of the set, or SCAN of the member keys on every master.
func (s *Store) Scan(ctx context.Context, ref *store.Ref, page func(ids []string) error) error {
	return same(s.core.Scan(ctx, ref, page))
}

// Contains implements [store.Store]: SMISMEMBER for a set, EXISTS for each member key, in one pipeline. A reserved
// key is never a member.
func (s *Store) Contains(ctx context.Context, ref *store.Ref, ids []string) ([]bool, error) {
	a, err := s.core.Contains(ctx, ref, ids)

	return a, same(err)
}

// Apply implements [store.Store].
func (s *Store) Apply(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	a, b, err := s.core.Apply(ctx, ref, change)

	return a, b, same(err)
}

// Replace implements [store.Store]: the staged import with the atomic swap of segmentadmin, under the lock that the
// token holds. The version key is not touched: the writer announces.
func (s *Store) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) (int64, error) {
	a, err := s.core.Replace(ctx, ref, rep)

	return a, same(err)
}

// Count implements [store.Store].
func (s *Store) Count(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	a, b, err := s.core.Count(ctx, ref, limit)

	return a, b, same(err)
}

// Announce implements [store.Store]: the version key is set by a script that checks the lock first.
func (s *Store) Announce(ctx context.Context, lease *store.Lease, key, value string) error {
	return same(s.core.Announce(ctx, lease, key, value))
}

// Value implements [store.Store].
func (s *Store) Value(ctx context.Context, key string) (string, bool, error) {
	a, b, err := s.core.Value(ctx, key)

	return a, b, same(err)
}

// WriteMeta implements [store.Store].
func (s *Store) WriteMeta(ctx context.Context, lease *store.Lease, key string, meta *store.MetaWrite) (int64, error) {
	a, err := s.core.WriteMeta(ctx, lease, key, meta)

	return a, same(err)
}

// SetPending implements [store.Store].
func (s *Store) SetPending(ctx context.Context, lease *store.Lease, key, id string) (string, error) {
	a, err := s.core.SetPending(ctx, lease, key, id)

	return a, same(err)
}

// ClearPending implements [store.Store].
func (s *Store) ClearPending(ctx context.Context, lease *store.Lease, key, id string) error {
	return same(s.core.ClearPending(ctx, lease, key, id))
}

// Meta implements [store.Store].
func (s *Store) Meta(ctx context.Context, key string) (store.Meta, bool, error) {
	a, b, err := s.core.Meta(ctx, key)

	return a, b, same(err)
}

// Add implements [store.Store]: it adds the members with no check of the lock.
func (s *Store) Add(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	a, err := s.core.Add(ctx, ref, ids)

	return a, same(err)
}

// Remove implements [store.Store]: it removes the members with no check of the lock.
func (s *Store) Remove(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	a, err := s.core.Remove(ctx, ref, ids)

	return a, same(err)
}

// Check implements [store.Store]: the server has no size limit that the adapter guards, so every plan is accepted.
func (*Store) Check(context.Context, *store.Ref, iter.Seq[string], iter.Seq[string]) error {
	return nil
}

// Concurrency implements [store.Store]: no preference, the writer decides.
func (*Store) Concurrency() int { return 0 }

// same hands an error of the core back as it is: the core already worded it, and a sentinel that it returns bare
// (such as [store.ErrUnsupported]) stays the same value, so callers may compare with ==.
func same(err error) error { return err }
