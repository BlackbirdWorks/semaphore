package redisadmin

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// ErrUnsupportedClient is returned for a go-redis client that is neither a node nor a cluster: it cannot be scanned.
var ErrUnsupportedClient = errors.New("the client cannot be scanned")

// Store is a [segmentadmin.Store] over go-redis: a single node or a cluster.
type Store struct {
	client redis.UniversalClient
	stage  *redis.Script
	commit *redis.Script
	unlock *redis.Script
	edit   *redis.Script
	lock   *redis.Script
	claim  *redis.Script
	apply  *redis.Script
	meta   *redis.Script
}

var _ segmentadmin.Store = (*Store)(nil)

// New returns a [segmentadmin.Store] over a go-redis client. Close closes the client.
func New(client redis.UniversalClient) *Store {
	return &Store{
		client: client,
		stage:  redis.NewScript(segmentadmin.StageScript),
		commit: redis.NewScript(segmentadmin.CommitScript),
		unlock: redis.NewScript(segmentadmin.UnlockScript),
		edit:   redis.NewScript(segmentadmin.EditScript),
		lock:   redis.NewScript(segmentadmin.LockScript),
		claim:  redis.NewScript(segmentadmin.ClaimScript),
		apply:  redis.NewScript(segmentadmin.ApplyScript),
		meta:   redis.NewScript(segmentadmin.MetaScript),
	}
}

func storeErr(op string, err error) error {
	return fmt.Errorf("%w: %s: %w", segmentadmin.ErrStore, op, err)
}

// Close implements [segmentadmin.Store].
func (s *Store) Close() { _ = s.client.Close() }

// Ping implements [segmentadmin.Store].
func (s *Store) Ping(ctx context.Context) error {
	err := s.client.Ping(ctx).Err()
	if err != nil {
		return storeErr("PING", err)
	}

	return nil
}

// SAdd implements [segmentadmin.Store].
func (s *Store) SAdd(ctx context.Context, key string, members []string, ttl time.Duration) (int64, error) {
	pipe := s.client.Pipeline()
	add := pipe.SAdd(ctx, key, toAny(members)...)

	if ttl > 0 {
		pipe.PExpire(ctx, key, ttl)
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		return 0, storeErr("SADD", err)
	}

	return add.Val(), nil
}

func toAny(members []string) []any {
	out := make([]any, len(members))
	for i, member := range members {
		out[i] = member
	}

	return out
}

// SRem implements [segmentadmin.Store].
func (s *Store) SRem(ctx context.Context, key string, members []string) (int64, error) {
	removed, err := s.client.SRem(ctx, key, toAny(members)...).Result()
	if err != nil {
		return 0, storeErr("SREM", err)
	}

	return removed, nil
}

// SetKeys implements [segmentadmin.Store].
func (s *Store) SetKeys(ctx context.Context, keys []string) (int64, error) {
	pipe := s.client.Pipeline()
	sets := make([]*redis.BoolCmd, len(keys))

	for i, key := range keys {
		sets[i] = pipe.SetNX(ctx, key, "1", 0)
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		return 0, storeErr("SET", err)
	}

	var created int64

	for _, one := range sets {
		if one.Val() {
			created++
		}
	}

	return created, nil
}

// Lock implements [segmentadmin.Store].
func (s *Store) Lock(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	held, err := s.lock.Run(ctx, s.client, []string{key}, token, ttl.Milliseconds()).Int64()
	if err != nil {
		return false, storeErr("EVAL", err)
	}

	return held == 1, nil
}

// Claim implements [segmentadmin.Store].
func (s *Store) Claim(ctx context.Context, lock, last, stale, tmp, token string) (bool, error) {
	keys := []string{lock, last, stale}
	if stale == "" {
		keys[2] = last // a key of the slot that the script does not touch
	}

	held, err := s.claim.Run(ctx, s.client, keys, token, tmp, segmentadmin.ScriptFlag(stale != "")).Int64()
	if err != nil {
		return false, storeErr("EVAL", err)
	}

	return held == 1, nil
}

// Unlock implements [segmentadmin.Store].
func (s *Store) Unlock(ctx context.Context, lock, last, committed, token string) error {
	err := s.unlock.Run(ctx, s.client, []string{lock, last, committed}, token).Err()
	if err != nil {
		return storeErr("EVAL", err)
	}

	return nil
}

// StageAdd implements [segmentadmin.Store].
func (s *Store) StageAdd(
	ctx context.Context, lock, tmp, token string, members []string, ttl time.Duration, first bool,
) (int64, segmentadmin.StageResult, error) {
	args := append([]any{token, ttl.Milliseconds(), segmentadmin.ScriptFlag(first)}, toAny(members)...)

	added, err := s.stage.Run(ctx, s.client, []string{lock, tmp}, args...).Int64()
	if err != nil {
		return 0, segmentadmin.Staged, storeErr("EVAL", err)
	}

	adds, result := segmentadmin.StageOf(added)

	return adds, result, nil
}

// EditSet implements [segmentadmin.Store].
func (s *Store) EditSet(
	ctx context.Context, lock, key string, members []string, remove bool,
) (int64, bool, error) {
	args := append([]any{segmentadmin.ScriptVerb(remove)}, toAny(members)...)

	changed, err := s.edit.Run(ctx, s.client, []string{lock, key}, args...).Int64()
	if err != nil {
		return 0, false, storeErr("EVAL", err)
	}

	return max(changed, 0), changed < 0, nil
}

// Commit implements [segmentadmin.Store].
func (s *Store) Commit(ctx context.Context, commit *segmentadmin.Commit) (segmentadmin.CommitResult, bool, error) {
	keys := []string{commit.Lock, commit.Tmp, commit.Live, commit.Old, commit.Committed, commit.Source}

	code, err := s.commit.Run(ctx, s.client, keys, commit.Token, commit.Want, commit.OldTTL.Milliseconds(),
		segmentadmin.ScriptFlag(commit.Empty), commit.Fingerprint).Int64()
	if err != nil {
		return segmentadmin.LockLost, false, storeErr("EVAL", err)
	}

	result, fell := segmentadmin.CommitOf(code)

	return result, fell, nil
}

// isUnknownCommand tells whether a server error says that the command does not exist (an old server without
// UNLINK). go-redis types the reply error ([redis.Error]) and strips the "ERR " some servers add; the reply has no
// code for it, so the text after that prefix is the only signal.
func isUnknownCommand(err error) bool {
	return redis.HasErrorPrefix(err, "unknown command")
}

// Unlink implements [segmentadmin.Store].
func (s *Store) Unlink(ctx context.Context, keys ...string) (int64, bool, error) {
	var (
		removed int64
		fell    bool
	)

	for _, key := range keys {
		count, err := s.client.Unlink(ctx, key).Result()
		if isUnknownCommand(err) {
			fell = true
			count, err = s.client.Del(ctx, key).Result()
		}

		if err != nil {
			return removed, fell, storeErr("UNLINK", err)
		}

		removed += count
	}

	return removed, fell, nil
}

// SetValue implements [segmentadmin.Store].
func (s *Store) SetValue(ctx context.Context, key, value string) error {
	err := s.client.Set(ctx, key, value, 0).Err()
	if err != nil {
		return storeErr("SET", err)
	}

	return nil
}

// Value implements [segmentadmin.Store].
func (s *Store) Value(ctx context.Context, key string) (string, bool, error) {
	val, err := s.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}

	if err != nil {
		return "", false, storeErr("GET", err)
	}

	return val, true, nil
}

// SCard implements [segmentadmin.Store].
func (s *Store) SCard(ctx context.Context, key string) (int64, error) {
	card, err := s.client.SCard(ctx, key).Result()
	if err != nil {
		return 0, storeErr("SCARD", err)
	}

	return card, nil
}

// KeyTTL implements [segmentadmin.Store].
func (s *Store) KeyTTL(ctx context.Context, key string) (bool, time.Duration, error) {
	// go-redis turns the replies -2 and -1 into durations of -2 and -1 nanoseconds
	ttl, err := s.client.PTTL(ctx, key).Result()
	if err != nil {
		return false, 0, storeErr("PTTL", err)
	}

	if ttl == segmentadmin.TTLMissing {
		return false, 0, nil
	}

	if ttl == segmentadmin.TTLNone {
		return true, 0, nil
	}

	return true, max(ttl, time.Millisecond), nil
}

// CountKeys implements [segmentadmin.Store].
func (s *Store) CountKeys(ctx context.Context, prefix string, limit int) (int, bool, error) {
	counter := segmentadmin.NewKeyCounter(limit)

	err := s.EachKey(ctx, prefix, func(keys []string) error {
		if counter.Add(keys) {
			return errCounted
		}

		return nil
	})
	if err != nil && !errors.Is(err, errCounted) {
		return counter.Count(), counter.More(), err
	}

	return counter.Count(), counter.More(), nil
}

// errCounted stops the scan of CountKeys when its counter is full.
var errCounted = errors.New("counted")

// EachKey implements [segmentadmin.Store].
func (s *Store) EachKey(ctx context.Context, prefix string, visit func(keys []string) error) error {
	var mu sync.Mutex

	each := func(ctx context.Context, node *redis.Client) error {
		return scanRedis(ctx, node, prefix, func(keys []string) error {
			mu.Lock()
			defer mu.Unlock()

			return visit(keys)
		})
	}

	var err error

	switch client := s.client.(type) {
	case *redis.ClusterClient:
		err = client.ForEachMaster(ctx, each)
	case *redis.Client:
		err = each(ctx, client)
	default:
		err = fmt.Errorf("%w: %T", ErrUnsupportedClient, s.client)
	}

	return err
}

// scanRedis reads the keys of one node.
func scanRedis(ctx context.Context, node *redis.Client, prefix string, visit func(keys []string) error) error {
	var cursor uint64

	for {
		keys, next, err := node.Scan(ctx, cursor, segmentadmin.ScanPattern(prefix), segmentadmin.ScanCount).Result()
		if err != nil {
			return storeErr("SCAN", err)
		}

		err = visit(keys)
		if err != nil {
			return err
		}

		if next == 0 {
			return nil
		}

		cursor = next
	}
}

// EachMember implements [segmentadmin.Store].
func (s *Store) EachMember(ctx context.Context, key string, visit func(members []string) error) error {
	var cursor uint64

	for {
		members, next, err := s.client.SScan(ctx, key, cursor, "", segmentadmin.ScanCount).Result()
		if err != nil {
			return storeErr("SSCAN", err)
		}

		err = visit(members)
		if err != nil {
			return err
		}

		if next == 0 {
			return nil
		}

		cursor = next
	}
}

// Fields implements [segmentadmin.Store].
func (s *Store) Fields(ctx context.Context, key string) ([]segmentadmin.Field, bool, error) {
	all, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, false, storeErr("HGETALL", err)
	}

	out := make([]segmentadmin.Field, 0, len(all))
	for name, value := range all {
		out = append(out, segmentadmin.Field{Name: name, Value: value})
	}

	slices.SortFunc(out, func(a, b segmentadmin.Field) int { return strings.Compare(a.Name, b.Name) })

	return out, len(out) > 0, nil
}

// ApplySet implements [segmentadmin.Store].
func (s *Store) ApplySet(ctx context.Context, apply *segmentadmin.Apply) (int64, bool, error) {
	pipe := s.client.Pipeline()
	cmds := make([]*redis.Cmd, len(apply.Batches))
	keys := []string{apply.Lock, apply.Key}

	for i, batch := range apply.Batches {
		args := append(
			[]any{apply.Token, apply.TTL.Milliseconds(), segmentadmin.ScriptVerb(apply.Remove)},
			toAny(batch)...)
		cmds[i] = s.apply.Eval(ctx, pipe, keys, args...)
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		return 0, true, storeErr("EVAL", err)
	}

	var (
		changed int64
		held    = true
	)

	for _, cmd := range cmds {
		count, valErr := cmd.Int64()
		if valErr != nil {
			return changed, held, storeErr("EVAL", valErr)
		}

		if count < 0 {
			held = false

			continue
		}

		changed += count
	}

	return changed, held, nil
}

// WriteMeta implements [segmentadmin.Store].
func (s *Store) WriteMeta(ctx context.Context, key string, meta *segmentadmin.MetaWrite) (int64, error) {
	version, err := s.meta.Run(ctx, s.client, []string{key}, meta.UpdatedAt, meta.Layout, meta.Mode, meta.Members,
		segmentadmin.ScriptFlag(meta.Relative)).Int64()
	if err != nil {
		return 0, storeErr("EVAL", err)
	}

	return version, nil
}
