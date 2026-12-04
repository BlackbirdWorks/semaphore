package valkeyadmin

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// scriptArgs is how many arguments the stage script takes before the members.
const scriptArgs = 3

// Store is a [segmentadmin.Store] over valkey-go: a single node, a sentinel set or a cluster.
type Store struct {
	client valkey.Client
	stage  *valkey.Lua
	commit *valkey.Lua
	unlock *valkey.Lua
	edit   *valkey.Lua
	lock   *valkey.Lua
	claim  *valkey.Lua
}

var _ segmentadmin.Store = (*Store)(nil)

// New returns a [segmentadmin.Store] over a valkey-go client. Close closes the client.
func New(client valkey.Client) *Store {
	return &Store{
		client: client,
		stage:  valkey.NewLuaScript(segmentadmin.StageScript),
		commit: valkey.NewLuaScript(segmentadmin.CommitScript),
		unlock: valkey.NewLuaScript(segmentadmin.UnlockScript),
		edit:   valkey.NewLuaScript(segmentadmin.EditScript),
		lock:   valkey.NewLuaScript(segmentadmin.LockScript),
		claim:  valkey.NewLuaScript(segmentadmin.ClaimScript),
	}
}

func storeErr(op string, err error) error {
	return fmt.Errorf("%w: %s: %w", segmentadmin.ErrStore, op, err)
}

// Close implements [segmentadmin.Store].
func (s *Store) Close() { s.client.Close() }

// Ping implements [segmentadmin.Store].
func (s *Store) Ping(ctx context.Context) error {
	err := s.client.Do(ctx, s.client.B().Ping().Build()).Error()
	if err != nil {
		return storeErr("PING", err)
	}

	return nil
}

// SAdd implements [segmentadmin.Store].
func (s *Store) SAdd(ctx context.Context, key string, members []string, ttl time.Duration) (int64, error) {
	cmds := valkey.Commands{s.client.B().Sadd().Key(key).Member(members...).Build()}
	if ttl > 0 {
		cmds = append(cmds, s.client.B().Pexpire().Key(key).Milliseconds(ttl.Milliseconds()).Build())
	}

	res := s.client.DoMulti(ctx, cmds...)
	for _, one := range res {
		err := one.Error()
		if err != nil {
			return 0, storeErr("SADD", err)
		}
	}

	added, err := res[0].AsInt64()
	if err != nil {
		return 0, storeErr("SADD", err)
	}

	return added, nil
}

// SRem implements [segmentadmin.Store].
func (s *Store) SRem(ctx context.Context, key string, members []string) (int64, error) {
	removed, err := s.client.Do(ctx, s.client.B().Srem().Key(key).Member(members...).Build()).AsInt64()
	if err != nil {
		return 0, storeErr("SREM", err)
	}

	return removed, nil
}

// SetKeys implements [segmentadmin.Store].
func (s *Store) SetKeys(ctx context.Context, keys []string) (int64, error) {
	cmds := make(valkey.Commands, len(keys))
	for i, key := range keys {
		cmds[i] = s.client.B().Set().Key(key).Value("1").Nx().Build()
	}

	var created int64

	for _, one := range s.client.DoMulti(ctx, cmds...) {
		msg, err := one.ToMessage()
		if err != nil && !valkey.IsValkeyNil(err) {
			return created, storeErr("SET", err)
		}

		if err == nil && !msg.IsNil() {
			created++
		}
	}

	return created, nil
}

// Lock implements [segmentadmin.Store].
func (s *Store) Lock(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	args := []string{token, strconv.FormatInt(ttl.Milliseconds(), 10)}

	held, err := s.lock.Exec(ctx, s.client, []string{key}, args).AsInt64()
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

	held, err := s.claim.Exec(ctx, s.client, keys, []string{token, tmp, segmentadmin.ScriptFlag(stale != "")}).AsInt64()
	if err != nil {
		return false, storeErr("EVAL", err)
	}

	return held == 1, nil
}

// Unlock implements [segmentadmin.Store].
func (s *Store) Unlock(ctx context.Context, lock, last, committed, token string) error {
	err := s.unlock.Exec(ctx, s.client, []string{lock, last, committed}, []string{token}).Error()
	if err != nil {
		return storeErr("EVAL", err)
	}

	return nil
}

// StageAdd implements [segmentadmin.Store].
func (s *Store) StageAdd(
	ctx context.Context, lock, tmp, token string, members []string, ttl time.Duration, first bool,
) (int64, segmentadmin.StageResult, error) {
	args := make([]string, 0, len(members)+scriptArgs)
	args = append(args, token, strconv.FormatInt(ttl.Milliseconds(), 10), segmentadmin.ScriptFlag(first))
	args = append(args, members...)

	added, err := s.stage.Exec(ctx, s.client, []string{lock, tmp}, args).AsInt64()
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
	args := append([]string{segmentadmin.ScriptVerb(remove)}, members...)

	changed, err := s.edit.Exec(ctx, s.client, []string{lock, key}, args).AsInt64()
	if err != nil {
		return 0, false, storeErr("EVAL", err)
	}

	return max(changed, 0), changed < 0, nil
}

// Commit implements [segmentadmin.Store].
func (s *Store) Commit(
	ctx context.Context,
	commit *segmentadmin.Commit,
) (segmentadmin.CommitResult, bool, error) {
	args := []string{
		commit.Token, strconv.FormatInt(commit.Want, 10), strconv.FormatInt(commit.OldTTL.Milliseconds(), 10),
		segmentadmin.ScriptFlag(commit.Empty), commit.Fingerprint,
	}
	keys := []string{commit.Lock, commit.Tmp, commit.Live, commit.Old, commit.Committed, commit.Source}

	code, err := s.commit.Exec(ctx, s.client, keys, args).AsInt64()
	if err != nil {
		return segmentadmin.LockLost, false, storeErr("EVAL", err)
	}

	result, fell := segmentadmin.CommitOf(code)

	return result, fell, nil
}

// isUnknownCommand tells whether a server error says that the command does not exist (an old server without
// UNLINK). The valkey-go error type ([valkey.ValkeyError]) carries the reply text and has no test for this reply,
// so the text after the "ERR " prefix is the only signal; [errors.As] also finds it inside a wrapped error.
func isUnknownCommand(err error) bool {
	var reply *valkey.ValkeyError
	if !errors.As(err, &reply) || reply.IsNil() {
		return false
	}

	text := strings.TrimPrefix(reply.Error(), "ERR ")

	return strings.HasPrefix(text, "unknown command")
}

// Unlink implements [segmentadmin.Store].
func (s *Store) Unlink(ctx context.Context, keys ...string) (int64, bool, error) {
	var (
		removed int64
		fell    bool
	)

	for _, key := range keys {
		count, err := s.client.Do(ctx, s.client.B().Unlink().Key(key).Build()).AsInt64()
		if isUnknownCommand(err) {
			fell = true
			count, err = s.client.Do(ctx, s.client.B().Del().Key(key).Build()).AsInt64()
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
	err := s.client.Do(ctx, s.client.B().Set().Key(key).Value(value).Build()).Error()
	if err != nil {
		return storeErr("SET", err)
	}

	return nil
}

// Value implements [segmentadmin.Store].
func (s *Store) Value(ctx context.Context, key string) (string, bool, error) {
	val, err := s.client.Do(ctx, s.client.B().Get().Key(key).Build()).ToString()
	if valkey.IsValkeyNil(err) {
		return "", false, nil
	}

	if err != nil {
		return "", false, storeErr("GET", err)
	}

	return val, true, nil
}

// SCard implements [segmentadmin.Store].
func (s *Store) SCard(ctx context.Context, key string) (int64, error) {
	card, err := s.client.Do(ctx, s.client.B().Scard().Key(key).Build()).AsInt64()
	if err != nil {
		return 0, storeErr("SCARD", err)
	}

	return card, nil
}

// KeyTTL implements [segmentadmin.Store].
func (s *Store) KeyTTL(ctx context.Context, key string) (bool, time.Duration, error) {
	ms, err := s.client.Do(ctx, s.client.B().Pttl().Key(key).Build()).AsInt64()
	if err != nil {
		return false, 0, storeErr("PTTL", err)
	}

	exists, ttl := segmentadmin.PTTLOf(ms)

	return exists, ttl, nil
}

// CountKeys implements [segmentadmin.Store].
func (s *Store) CountKeys(ctx context.Context, prefix string, limit int) (int, bool, error) {
	nodes := []valkey.Client{s.client}

	if s.client.Mode() == valkey.ClientModeCluster {
		nodes = nodes[:0]

		for _, node := range s.client.Nodes() {
			role, err := node.Do(ctx, node.B().Role().Build()).ToArray()
			if err != nil {
				return 0, false, storeErr("ROLE", err)
			}

			if name, _ := role[0].ToString(); name == "master" {
				nodes = append(nodes, node)
			}
		}
	}

	counter := segmentadmin.NewKeyCounter(limit)

	for _, node := range nodes {
		err := scanNode(ctx, node, prefix, counter)
		if err != nil {
			return counter.Count(), counter.More(), err
		}

		if counter.More() {
			break
		}
	}

	return counter.Count(), counter.More(), nil
}

// scanNode counts the keys of one node.
func scanNode(ctx context.Context, node valkey.Client, prefix string, counter *segmentadmin.KeyCounter) error {
	var cursor uint64

	for {
		entry, err := node.Do(
			ctx,
			node.B().
				Scan().
				Cursor(cursor).
				Match(segmentadmin.ScanPattern(prefix)).
				Count(segmentadmin.ScanCount).
				Build(),
		).AsScanEntry()
		if err != nil {
			return storeErr("SCAN", err)
		}

		if counter.Add(entry.Elements) {
			return nil
		}

		cursor = entry.Cursor
		if cursor == 0 {
			return nil
		}
	}
}
