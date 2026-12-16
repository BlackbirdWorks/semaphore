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
// It was verified against a single Redis node (and a single Valkey node). A cluster and a sentinel set are not tested:
// the key layout is built for a cluster (the lock, the set and the metadata of a segment share a slot), but no run has
// proven it.
package redisstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("segments: nil redis client")
	// ErrRetries is returned by [New] for a client that resends a failed command: set MaxRetries to -1.
	ErrRetries = errors.New("segments: the redis client retries commands: set MaxRetries to -1")
)

// pairWidth is the items of a name and a value.
const pairWidth = 2

// lookupBatch is how many ids one lookup command carries.
const lookupBatch = 1000

// Store is a [store.Store] over a go-redis client.
type Store struct {
	client redis.UniversalClient
	admin  *redisadmin.Store
}

var _ store.Store = (*Store)(nil)

// New returns a store over the client. A client that resends commands is refused with [ErrRetries].
func New(client redis.UniversalClient) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	if retries(client) {
		return nil, ErrRetries
	}

	return &Store{client: client, admin: redisadmin.New(client)}, nil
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

func keysOf(ref *store.Ref, token string) (segmentadmin.RunKeys, error) {
	keys, err := segmentadmin.ImportKeys(ref.Key, token)
	if err != nil {
		return keys, fmt.Errorf("keys of the segment: %w", err)
	}

	return keys, nil
}

// Lock implements [store.Store].
func (s *Store) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	keys, err := keysOf(ref, token)
	if err != nil {
		return false, err
	}

	held, err := s.admin.Lock(ctx, keys.Lock, token, ttl)
	if err != nil {
		return false, fmt.Errorf("lock: %w", err)
	}

	return held, nil
}

// Renew implements [store.Store]: the script pushes the life of the lock key only while the key holds the token.
func (s *Store) Renew(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) error {
	keys, err := keysOf(ref, token)
	if err != nil {
		return err
	}

	held, err := s.admin.Renew(ctx, keys.Lock, token, ttl)
	if err != nil {
		return fmt.Errorf("renew the lock: %w", err)
	}

	if !held {
		return fmt.Errorf("renew the lock: %w", store.ErrLockNotHeld)
	}

	return nil
}

// Unlock implements [store.Store].
func (s *Store) Unlock(ctx context.Context, ref *store.Ref, token string) error {
	keys, err := keysOf(ref, token)
	if err != nil {
		return err
	}

	err = s.admin.Unlock(ctx, keys.Lock, keys.Last, keys.Committed, token)
	if err != nil {
		return fmt.Errorf("unlock: %w", err)
	}

	return nil
}

// Scan implements [store.Store]: SSCAN of the set, or SCAN of the member keys on every master.
func (s *Store) Scan(ctx context.Context, ref *store.Ref, page func(ids []string) error) error {
	if ref.Layout != store.LayoutKeys {
		err := s.admin.EachMember(ctx, ref.Key, page)
		if err != nil {
			return fmt.Errorf("scan the set: %w", err)
		}

		return nil
	}

	keys, err := keysOf(ref, "")
	if err != nil {
		return err
	}

	err = s.admin.EachKey(ctx, ref.Key, func(found []string) error {
		return page(memberIDs(ref, &keys, found))
	})
	if err != nil {
		return fmt.Errorf("scan the member keys: %w", err)
	}

	return nil
}

// memberIDs gives the ids of the member keys among keys found under the prefix: the control keys of the segment (the
// lock, the import keys, the metadata, the version key) and the prefix itself are not members.
func memberIDs(ref *store.Ref, keys *segmentadmin.RunKeys, found []string) []string {
	ids := make([]string, 0, len(found))

	for _, key := range found {
		if len(key) == len(ref.Key) || key == keys.Lock || slices.Contains(ref.Reserved, key) {
			continue
		}

		ids = append(ids, key[len(ref.Key):])
	}

	return ids
}

// Contains implements [store.Store]: SMISMEMBER for a set, EXISTS for each member key, in one pipeline. A reserved key
// is never a member.
func (s *Store) Contains(ctx context.Context, ref *store.Ref, ids []string) ([]bool, error) {
	if len(ids) == 0 {
		return []bool{}, nil
	}

	keys := ref.Layout == store.LayoutKeys
	pipe := s.client.Pipeline()

	var (
		sets   []*redis.BoolSliceCmd
		exists []*redis.IntCmd
	)

	for batch := range slices.Chunk(ids, lookupBatch) {
		if !keys {
			members := make([]any, len(batch))
			for i, id := range batch {
				members[i] = id
			}

			sets = append(sets, pipe.SMIsMember(ctx, ref.Key, members...))

			continue
		}

		for _, id := range batch {
			exists = append(exists, pipe.Exists(ctx, ref.Key+id))
		}
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		return nil, storeErr("LOOKUP", err)
	}

	out, err := answers(sets, exists, len(ids))
	if err != nil {
		return nil, err
	}

	if keys {
		for i, id := range ids {
			if slices.Contains(ref.Reserved, ref.Key+id) {
				out[i] = false
			}
		}
	}

	return out, nil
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

	if len(out) != want {
		return nil, fmt.Errorf("%w: %d answers for %d ids", store.ErrBadReply, len(out), want)
	}

	return out, nil
}

// storeErr classes an error of a store command (see [segmentadmin.StoreErr]); the text is the one of the class.
func storeErr(command string, err error) error {
	return fmt.Errorf("%w", segmentadmin.StoreErr(command, err))
}

// Apply implements [store.Store].
func (s *Store) Apply(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	if change.Token == "" {
		return 0, false, fmt.Errorf("%w: apply needs a token", store.ErrBadOptions)
	}

	if ref.Layout == store.LayoutKeys {
		return s.applyKeys(ctx, ref, change)
	}

	keys, err := keysOf(ref, change.Token)
	if err != nil {
		return 0, false, err
	}

	changed, held, err := s.admin.ApplySet(ctx, &segmentadmin.Apply{
		Lock: keys.Lock, Token: change.Token, Key: ref.Key, Batches: change.Batches, TTL: change.TTL,
		Remove: change.Remove,
	})
	if err != nil {
		return changed, held, fmt.Errorf("apply: %w", err)
	}

	return changed, held, nil
}

// Replace implements [store.Store]: the staged import with the atomic swap of segmentadmin, under the lock that the
// token holds. The version key is not touched: the writer announces.
func (s *Store) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) (int64, error) {
	if rep.Token == "" {
		return 0, fmt.Errorf("%w: replace needs a token", store.ErrBadOptions)
	}

	if ref.Layout == store.LayoutKeys {
		return 0, store.ErrUnsupported
	}

	next, stop := iter.Pull(rep.IDs)
	defer stop()

	target := &segmentadmin.Target{Name: ref.Name, Key: ref.Key, Layout: redisproto.LayoutSet}

	report, err := segmentadmin.Import(ctx, s.admin, target, &pulled{next: next}, &segmentadmin.ImportOptions{
		Token:      rep.Token,
		BatchSize:  rep.BatchSize,
		TempTTL:    rep.TTL,
		LockTTL:    rep.TTL,
		AllowEmpty: rep.AllowEmpty,
		Held:       true,
	})

	var writes int64
	if report != nil {
		writes = report.Batches
		if report.Swapped {
			writes++
		}
	}

	if errors.Is(err, segmentadmin.ErrSwapUnknown) || errors.Is(err, segmentadmin.ErrSwapped) ||
		errors.Is(err, segmentadmin.ErrNotBumped) {
		return writes, fmt.Errorf("swap: %w: %w", store.ErrMaybeChanged, err)
	}

	if errors.Is(err, segmentadmin.ErrLockLost) { // nothing was swapped: the lock of the token ended or was taken over
		return writes, fmt.Errorf("swap: %w: %w", store.ErrLockNotHeld, err)
	}

	if err != nil {
		return writes, fmt.Errorf("swap: %w", err)
	}

	return writes, nil
}

// pulled is a [segmentadmin.Source] over a pull iterator of ids.
type pulled struct {
	next func() (string, bool)
	line int
}

// Next implements [segmentadmin.Source].
func (p *pulled) Next() (segmentadmin.Record, error) {
	id, ok := p.next()
	if !ok {
		return segmentadmin.Record{Line: p.line}, io.EOF
	}

	p.line++

	return segmentadmin.Record{ID: id, Line: p.line}, nil
}

// Count implements [store.Store].
func (s *Store) Count(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	if ref.Layout == store.LayoutKeys {
		return s.countKeys(ctx, ref, limit)
	}

	card, err := s.admin.SCard(ctx, ref.Key)
	if err != nil {
		return 0, false, fmt.Errorf("count: %w", err)
	}

	return card, false, nil
}

// Announce implements [store.Store]: the version key is set by a script that checks the lock first.
func (s *Store) Announce(ctx context.Context, lease *store.Lease, key, value string) error {
	guard, err := s.guard(ctx, lease, key)
	if err != nil {
		return fmt.Errorf("announce: %w", err)
	}

	err = s.admin.Announce(ctx, guard, key, value)
	if err != nil {
		return fmt.Errorf("announce: %w", lockErr(err))
	}

	return nil
}

// lockErr maps the refusal of a guarded script to the port's [store.ErrLockNotHeld].
func lockErr(err error) error {
	if errors.Is(err, segmentadmin.ErrNotHeld) {
		return fmt.Errorf("%w: %w", store.ErrLockNotHeld, err)
	}

	return err
}

// Value implements [store.Store].
func (s *Store) Value(ctx context.Context, key string) (string, bool, error) {
	value, ok, err := s.admin.Value(ctx, key)
	if err != nil {
		return "", false, fmt.Errorf("value: %w", err)
	}

	return value, ok, nil
}

// WriteMeta implements [store.Store].
func (s *Store) WriteMeta(ctx context.Context, lease *store.Lease, key string, meta *store.MetaWrite) (int64, error) {
	guard, err := s.guard(ctx, lease, key)
	if err != nil {
		return 0, fmt.Errorf("write the metadata: %w", err)
	}

	write := &segmentadmin.MetaWrite{
		UpdatedAt: meta.UpdatedAt.UTC().Format(time.RFC3339Nano), Layout: string(meta.Layout), Mode: string(meta.Mode),
		Members: meta.Members, HasMembers: meta.HasMembers, ClearPending: meta.ClearPending,
		VersionOnly: meta.VersionOnly, Epoch: meta.Epoch,
	}
	if meta.CountSet != nil {
		write.CountKey = meta.CountSet.Key
	}

	version, err := s.admin.WriteMeta(ctx, guard, key, write)
	if err != nil {
		return 0, fmt.Errorf("write the metadata: %w", lockErr(err))
	}

	return version, nil
}

// SetPending implements [store.Store].
func (s *Store) SetPending(ctx context.Context, lease *store.Lease, key, id string) (string, error) {
	guard, err := s.guard(ctx, lease, key)
	if err != nil {
		return "", fmt.Errorf("mark pending: %w", err)
	}

	previous, err := s.admin.SetPending(ctx, guard, key, id)
	if err != nil {
		return "", fmt.Errorf("mark pending: %w", lockErr(err))
	}

	return previous, nil
}

// Check implements [store.Store]: the server has no size limit that the adapter guards, so every plan is accepted.
func (*Store) Check(context.Context, *store.Ref, iter.Seq[string], iter.Seq[string]) error {
	return nil
}

// ClearPending implements [store.Store].
func (s *Store) ClearPending(ctx context.Context, lease *store.Lease, key, id string) error {
	guard, err := s.guard(ctx, lease, key)
	if err != nil {
		return fmt.Errorf("clear pending: %w", err)
	}

	err = s.admin.ClearPending(ctx, guard, key, id)
	if err != nil {
		return fmt.Errorf("clear pending: %w", lockErr(err))
	}

	return nil
}

// Concurrency implements [store.Store]: no preference, the writer decides.
func (*Store) Concurrency() int { return 0 }

// Meta implements [store.Store].
func (s *Store) Meta(ctx context.Context, key string) (store.Meta, bool, error) {
	fields, ok, err := s.admin.Fields(ctx, key)
	if err != nil {
		return store.Meta{}, false, fmt.Errorf("read the metadata: %w", err)
	}

	if !ok {
		return store.Meta{}, false, nil
	}

	pairs := make([]string, 0, len(fields)*pairWidth)

	var pending string

	for _, field := range fields {
		if field.Name == redisproto.MetaFieldPending {
			pending = field.Value

			continue
		}

		pairs = append(pairs, field.Name, field.Value)
	}

	if len(pairs) == 0 { // only a pending mark: no change was recorded yet
		return store.Meta{Pending: pending}, false, nil
	}

	decoded, err := redisproto.DecodeMeta(pairs)
	if err != nil {
		return store.Meta{}, true, fmt.Errorf("read the metadata: %w: %w", store.ErrBadMeta, err)
	}

	return store.Meta{
		UpdatedAt: decoded.UpdatedAt, Layout: store.Layout(decoded.Layout), Mode: store.Mode(decoded.Mode),
		Version: decoded.Version, Members: decoded.Members, HasMembers: decoded.HasMembers, Epoch: decoded.Epoch,
		Pending: pending,
	}, true, nil
}

// Add implements [store.Store]: it adds the members with no check of the lock.
func (s *Store) Add(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	return s.put(ctx, ref, ids, false)
}

// Remove implements [store.Store]: it removes the members with no check of the lock.
func (s *Store) Remove(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	return s.put(ctx, ref, ids, true)
}

// put does the write of [Store.Add] and [Store.Remove]: SADD or SREM of the ids, or the creation or removal of the
// member keys, with no check of the lock.
func (s *Store) put(ctx context.Context, ref *store.Ref, ids []string, remove bool) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}

	if ref.Layout == store.LayoutKeys {
		keys := make([]string, len(ids))
		for i, id := range ids {
			keys[i] = ref.Key + id
		}

		var total int64

		for chunk := range slices.Chunk(keys, keysChunk) {
			done, err := s.writeKeys(ctx, chunk, remove)
			total += done

			if err != nil {
				return total, err
			}
		}

		return total, nil
	}

	var (
		changed int64
		err     error
	)

	if remove {
		changed, err = s.client.SRem(ctx, ref.Key, anys(ids)...).Result()
	} else {
		changed, err = s.client.SAdd(ctx, ref.Key, anys(ids)...).Result()
	}

	if err != nil {
		if remove {
			return 0, storeErr("SREM", err)
		}

		return 0, storeErr("SADD", err)
	}

	return changed, nil
}

// countKeys counts the member keys with SCAN, up to limit, leaving the control keys out before they count toward the
// limit, as a scan does.
func (s *Store) countKeys(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	keys, err := keysOf(ref, "")
	if err != nil {
		return 0, false, err
	}

	counter := segmentadmin.NewKeyCounter(limit)

	err = s.admin.EachKey(ctx, ref.Key, func(found []string) error {
		if counter.Add(memberIDs(ref, &keys, found)) {
			return errCounted
		}

		return nil
	})
	if err != nil && !errors.Is(err, errCounted) {
		return int64(counter.Count()), counter.More(), fmt.Errorf("count: %w", err)
	}

	return int64(counter.Count()), counter.More(), nil
}

// errCounted stops the scan of countKeys when its counter is full.
var errCounted = errors.New("counted")

// keysChunk is how many member keys one request of the keys layout carries. The lock is renewed strictly right before
// each request, so a lock that is lost lets through at most one chunk.
const keysChunk = 500

// applyKeys writes the member keys in chunks of [keysChunk], each preceded by a strict check of the lock with its own
// script. A script cannot do the write too: the member keys lie in other cluster slots than the lock key (and than
// each other), and a script may only touch keys of one slot, so no single step covers both. The window that is left is
// the one request in flight.
func (s *Store) applyKeys(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	lock, err := keysOf(ref, change.Token)
	if err != nil {
		return 0, false, err
	}

	var keys []string

	for _, batch := range change.Batches {
		for _, id := range batch {
			keys = append(keys, ref.Key+id)
		}
	}

	var total int64

	for chunk := range chunks(keys) {
		_, held, checkErr := s.admin.ApplySet(ctx, &segmentadmin.Apply{
			Lock: lock.Lock, Token: change.Token, Key: lock.Lock, Batches: [][]string{{}}, TTL: change.TTL,
		})
		if checkErr != nil {
			return total, held, fmt.Errorf("check the lock: %w", checkErr)
		}

		if !held {
			return total, false, nil
		}

		done, writeErr := s.writeKeys(ctx, chunk, change.Remove)
		total += done

		if writeErr != nil {
			return total, true, writeErr
		}
	}

	return total, true, nil
}

// chunks cuts the keys of a call in requests; a call without a key is one empty chunk, which still checks the lock.
func chunks(keys []string) iter.Seq[[]string] {
	if len(keys) == 0 {
		return func(yield func([]string) bool) { _ = yield(nil) }
	}

	return slices.Chunk(keys, keysChunk)
}

// writeKeys sends one chunk.
func (s *Store) writeKeys(ctx context.Context, keys []string, remove bool) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}

	if remove {
		removed, _, err := s.admin.Unlink(ctx, keys...)
		if err != nil {
			return removed, fmt.Errorf("remove the member keys: %w", err)
		}

		return removed, nil
	}

	created, err := s.admin.SetKeys(ctx, keys)
	if err != nil {
		return created, fmt.Errorf("create the member keys: %w", err)
	}

	return created, nil
}

// guard is the guard of a mutating call whose write touches the key target. The lock key and the target lie in one
// slot in the key layout of the writer, and then the script of the write checks the lock itself. When they do not (a
// segment whose set key and metadata key were given other hash tags) no script can span them: the lock is renewed
// strictly with a command of its own right before the write, which leaves a window of that one command.
func (s *Store) guard(ctx context.Context, lease *store.Lease, target string) (*segmentadmin.Guard, error) {
	err := lease.Check()
	if err != nil {
		return nil, fmt.Errorf("check the lease: %w", err)
	}

	keys, err := keysOf(lease.Ref, lease.Token)
	if err != nil {
		return nil, err
	}

	guard := &segmentadmin.Guard{Lock: keys.Lock, Token: lease.Token}
	if segmentadmin.Slot(keys.Lock) == segmentadmin.Slot(target) {
		return guard, nil
	}

	err = s.Renew(ctx, lease.Ref, lease.Token, lease.TTL)
	if err != nil {
		return nil, err
	}

	guard.Unchecked = true

	return guard, nil
}

// anys gives ids as the arguments of a go-redis command.
func anys(ids []string) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}

	return out
}
