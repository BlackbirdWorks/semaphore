// Package redisstore is the store adapter of the segment writer over a go-redis client that the caller owns: a single
// node, a sentinel set or a cluster. The writer never closes the client.
//
// The client must have MaxRetries -1 (no retries): the writer counts what each command changed, and a pipeline that
// the client sends again after a lost reply is counted as zero, so a change that was made goes unannounced. The
// adapter does not own the client, but [New] refuses a *redis.Client (also one made by redis.NewFailoverClient) or a
// *redis.ClusterClient that would resend; it cannot see the options of another kind of client (a ring, a wrapper) and
// takes it on trust. Give it a client that is instrumented (the redisotel package of go-redis) and every command is a
// client span.
//
// Set ContextTimeoutEnabled: without it a command that waits on the socket ends at the ReadTimeout of the client (not
// at all with -1), not at the deadline of the writer. Only the count of the members for the metadata is bounded anyway.
// A count that the writer stopped waiting for keeps one connection of the pool until that read timeout ends it.
//
// It was verified against a single Redis node (and a single Valkey node). A cluster and a sentinel set are not tested:
// the key layout is built for a cluster (the lock, the set and the metadata of a segment share a slot), but no run has
// proven it.
package redisstore

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/internal/storecore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// lookupBatch is how many ids one lookup command carries.
const lookupBatch = 1000

var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("segments: nil redis client")
	// ErrRetries is returned by [New] for a client that resends a failed command: set MaxRetries to -1.
	ErrRetries = errors.New("segments: the redis client retries commands: set MaxRetries to -1")
)

var _ store.Store = (*Store)(nil)

// Store is a [store.Store] over a go-redis client.
type Store struct {
	core *storecore.Store
}

// backend is the admin store of the client and the two plain commands of the core.
type backend struct {
	*redisadmin.Store

	client redis.UniversalClient
}

// New returns a store over the client. A client that resends commands is refused with [ErrRetries].
func New(client redis.UniversalClient) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	if retries(client) {
		return nil, ErrRetries
	}

	return &Store{core: storecore.New(&backend{Store: redisadmin.New(client), client: client})}, nil
}

// retries tells whether the client resends a command (go-redis turns MaxRetries -1 into 0 when it makes the client).
func retries(client redis.UniversalClient) bool {
	switch typed := client.(type) {
	case *redis.Client:
		return typed.Options().MaxRetries > 0
	case *redis.ClusterClient:
		return typed.Options().MaxRetries > 0
	}

	return false
}

// Lookup implements [storecore.Backend]: SMISMEMBER for a set, EXISTS for each member key, in one pipeline.
func (b *backend) Lookup(ctx context.Context, key string, ids []string, keysLayout bool) ([]bool, error) {
	pipe := b.client.Pipeline()

	var (
		sets   []*redis.BoolSliceCmd
		exists []*redis.IntCmd
	)

	for batch := range slices.Chunk(ids, lookupBatch) {
		if !keysLayout {
			sets = append(sets, pipe.SMIsMember(ctx, key, anys(batch)...))

			continue
		}

		for _, id := range batch {
			exists = append(exists, pipe.Exists(ctx, key+id))
		}
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		return nil, storeErr("LOOKUP", err)
	}

	return answers(sets, exists, len(ids))
}

// answers reads the replies of a lookup: one integer for each EXISTS, or a list of flags for each SMISMEMBER.
func answers(sets []*redis.BoolSliceCmd, exists []*redis.IntCmd, want int) ([]bool, error) {
	out := make([]bool, 0, want)

	for _, cmd := range exists {
		n, err := cmd.Result()
		if err != nil {
			return nil, storeErr("EXISTS", err)
		}

		out = append(out, n > 0)
	}

	for _, cmd := range sets {
		flags, err := cmd.Result()
		if err != nil {
			return nil, storeErr("SMISMEMBER", err)
		}

		out = append(out, flags...)
	}

	return out, nil
}

// storeErr classes an error of a store command (see [segmentadmin.StoreErr]); the text is the one of the class.
func storeErr(command string, err error) error {
	return fmt.Errorf("redis store: %w", segmentadmin.StoreErr(command, err, redisadmin.ReplyText(err)))
}

// Put implements [storecore.Backend]: SADD or SREM of the ids.
func (b *backend) Put(ctx context.Context, key string, ids []string, remove bool) (int64, error) {
	var (
		changed int64
		err     error
	)

	if remove {
		changed, err = b.client.SRem(ctx, key, anys(ids)...).Result()
	} else {
		changed, err = b.client.SAdd(ctx, key, anys(ids)...).Result()
	}

	if err != nil {
		if remove {
			return 0, storeErr("SREM", err)
		}

		return 0, storeErr("SADD", err)
	}

	return changed, nil
}

// anys gives ids as the arguments of a go-redis command.
func anys(ids []string) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}

	return out
}

// Lock implements [store.Store].
func (s *Store) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	a, err := s.core.Lock(ctx, ref, token, ttl)
	if err != nil {
		return a, fmt.Errorf("redisstore: lock: %w", err)
	}

	return a, nil
}

// Renew implements [store.Store]: the script pushes the life of the lock key only while the key holds the token.
func (s *Store) Renew(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) error {
	err := s.core.Renew(ctx, ref, token, ttl)
	if err != nil {
		return fmt.Errorf("redisstore: renew: %w", err)
	}

	return nil
}

// Unlock implements [store.Store].
func (s *Store) Unlock(ctx context.Context, ref *store.Ref, token string) error {
	err := s.core.Unlock(ctx, ref, token)
	if err != nil {
		return fmt.Errorf("redisstore: unlock: %w", err)
	}

	return nil
}

// Scan implements [store.Store]: SSCAN of the set, or SCAN of the member keys on every master.
func (s *Store) Scan(ctx context.Context, ref *store.Ref, page func(ids []string) error) error {
	err := s.core.Scan(ctx, ref, page)
	if err != nil {
		return fmt.Errorf("redisstore: scan: %w", err)
	}

	return nil
}

// Contains implements [store.Store]: SMISMEMBER for a set, EXISTS for each member key, in one pipeline. A reserved
// key is never a member.
func (s *Store) Contains(ctx context.Context, ref *store.Ref, ids []string) ([]bool, error) {
	a, err := s.core.Contains(ctx, ref, ids)
	if err != nil {
		return a, fmt.Errorf("redisstore: contains: %w", err)
	}

	return a, nil
}

// Apply implements [store.Store].
func (s *Store) Apply(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	a, b, err := s.core.Apply(ctx, ref, change)
	if err != nil {
		return a, b, fmt.Errorf("redisstore: apply: %w", err)
	}

	return a, b, nil
}

// Replace implements [store.Store]: the staged import with the atomic swap of segmentadmin, under the lock that the
// token holds. The version key is not touched: the writer announces.
func (s *Store) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) (int64, error) {
	a, err := s.core.Replace(ctx, ref, rep)
	if err != nil {
		return a, fmt.Errorf("redisstore: replace: %w", err)
	}

	return a, nil
}

// Count implements [store.Store].
func (s *Store) Count(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	a, b, err := s.core.Count(ctx, ref, limit)
	if err != nil {
		return a, b, fmt.Errorf("redisstore: count: %w", err)
	}

	return a, b, nil
}

// Announce implements [store.Store]: the version key is set by a script that checks the lock first.
func (s *Store) Announce(ctx context.Context, lease *store.Lease, key, value string) error {
	err := s.core.Announce(ctx, lease, key, value)
	if err != nil {
		return fmt.Errorf("redisstore: announce: %w", err)
	}

	return nil
}

// Value implements [store.Store].
func (s *Store) Value(ctx context.Context, key string) (string, bool, error) {
	a, b, err := s.core.Value(ctx, key)
	if err != nil {
		return a, b, fmt.Errorf("redisstore: value: %w", err)
	}

	return a, b, nil
}

// WriteMeta implements [store.Store].
func (s *Store) WriteMeta(ctx context.Context, lease *store.Lease, key string, meta *store.MetaWrite) (int64, error) {
	a, err := s.core.WriteMeta(ctx, lease, key, meta)
	if err != nil {
		return a, fmt.Errorf("redisstore: writemeta: %w", err)
	}

	return a, nil
}

// SetPending implements [store.Store].
func (s *Store) SetPending(ctx context.Context, lease *store.Lease, key, id string) (string, error) {
	a, err := s.core.SetPending(ctx, lease, key, id)
	if err != nil {
		return a, fmt.Errorf("redisstore: setpending: %w", err)
	}

	return a, nil
}

// ClearPending implements [store.Store].
func (s *Store) ClearPending(ctx context.Context, lease *store.Lease, key, id string) error {
	err := s.core.ClearPending(ctx, lease, key, id)
	if err != nil {
		return fmt.Errorf("redisstore: clearpending: %w", err)
	}

	return nil
}

// Meta implements [store.Store].
func (s *Store) Meta(ctx context.Context, key string) (store.Meta, bool, error) {
	a, b, err := s.core.Meta(ctx, key)
	if err != nil {
		return a, b, fmt.Errorf("redisstore: meta: %w", err)
	}

	return a, b, nil
}

// Add implements [store.Store]: it adds the members with no check of the lock.
func (s *Store) Add(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	a, err := s.core.Add(ctx, ref, ids)
	if err != nil {
		return a, fmt.Errorf("redisstore: add: %w", err)
	}

	return a, nil
}

// Remove implements [store.Store]: it removes the members with no check of the lock.
func (s *Store) Remove(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	a, err := s.core.Remove(ctx, ref, ids)
	if err != nil {
		return a, fmt.Errorf("redisstore: remove: %w", err)
	}

	return a, nil
}

// Check implements [store.Store]: the server has no size limit that the adapter guards, so every plan is accepted.
func (*Store) Check(context.Context, *store.Ref, iter.Seq[string], iter.Seq[string]) error {
	return nil
}

// Concurrency implements [store.Store]: no preference, the writer decides.
func (*Store) Concurrency() int { return 0 }
