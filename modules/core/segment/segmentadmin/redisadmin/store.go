package redisadmin

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// pairLen is the length of the reply of the set-pending script: a status and the replaced id.
const pairLen = 2

// unlinkBatch is how many keys one UNLINK or DEL carries on a client that is not a cluster.
const unlinkBatch = 1000

// applyScriptText is the apply script, sent whole for the batches that EVALSHA could not run.
const applyScriptText = segmentadmin.ApplyScript

// ErrUnsupportedClient is returned for a go-redis client that is neither a node nor a cluster: it cannot be scanned.
var ErrUnsupportedClient = errors.New("the client cannot be scanned")

var _ segmentadmin.Store = (*Store)(nil)

// errBadReply is a reply that is not the shape of the script.
var errBadReply = errors.New("unexpected reply")

// errCounted stops the scan of CountKeys when its counter is full.
var errCounted = errors.New("counted")

// errNoScript is the NOSCRIPT that stayed after the script was sent whole.
var errNoScript = errors.New("NOSCRIPT after EVAL")

// Store is a [segmentadmin.Store] over go-redis: a single node or a cluster.
type Store struct {
	client   redis.UniversalClient
	stage    *redis.Script
	commit   *redis.Script
	renew    *redis.Script
	unlock   *redis.Script
	lock     *redis.Script
	claim    *redis.Script
	apply    *redis.Script
	meta     *redis.Script
	unpend   *redis.Script
	setpend  *redis.Script
	announce *redis.Script
}

// keyScan is the state of one EachKey call: the first error, whoever meets it, kept under the lock of visit.
type keyScan struct {
	cancel context.CancelFunc
	first  error
	mu     sync.Mutex
}

// pager reads the page of a set at cursor.
type pager func(ctx context.Context, key string, cursor uint64) ([]string, uint64, error)

// applyTotals is what the batches of one ApplySet changed so far.
type applyTotals struct {
	changed int64
	held    bool
}

// New returns a [segmentadmin.Store] over a go-redis client. Close closes the client.
func New(client redis.UniversalClient) *Store {
	return &Store{
		client:   client,
		stage:    redis.NewScript(segmentadmin.StageScript),
		commit:   redis.NewScript(segmentadmin.CommitScript),
		unlock:   redis.NewScript(segmentadmin.UnlockScript),
		lock:     redis.NewScript(segmentadmin.LockScript),
		renew:    redis.NewScript(segmentadmin.RenewScript),
		claim:    redis.NewScript(segmentadmin.ClaimScript),
		apply:    redis.NewScript(segmentadmin.ApplyScript),
		meta:     redis.NewScript(segmentadmin.MetaScript),
		unpend:   redis.NewScript(segmentadmin.ClearPendingScript),
		setpend:  redis.NewScript(segmentadmin.SetPendingScript),
		announce: redis.NewScript(segmentadmin.AnnounceScript),
	}
}

// storeErr classes an error of a store command (see [segmentadmin.StoreErr]); the text is the one of the class.
func storeErr(command string, err error) error {
	return fmt.Errorf("redis admin: %w", segmentadmin.StoreErr(command, err, ReplyText(err)))
}

// ReplyText is the text of the error reply of the store in err, found through any wrap of the step that failed, as
// [segmentadmin.StoreErr] reads it. It is "" for an error that is no reply (a dial or a deadline failure), whatever its
// text.
func ReplyText(err error) string {
	reply, replied := errors.AsType[redis.Error](err)
	if !replied {
		return ""
	}

	return reply.Error()
}

// scanErr is the failure of a page of a scan, see [segmentadmin.Interrupted].
func scanErr(ctx context.Context, pages int, redirected bool, command string, err error) error {
	if !segmentadmin.Interrupted(ctx, pages, redirected || segmentadmin.Lost(err)) {
		return storeErr(command, err)
	}

	return fmt.Errorf("%w: %w", segment.ErrScanInterrupted, storeErr(command, err))
}

// Close implements [segmentadmin.Store].
//
//nolint:errcheck // best-effort close during teardown or error rollback
func (s *Store) Close() { _ = s.client.Close() }

// Ping implements [segmentadmin.Store].
func (s *Store) Ping(ctx context.Context) error {
	err := s.client.Ping(ctx).Err()
	if err != nil {
		return storeErr("PING", err)
	}

	return nil
}

func toAny(members []string) []any {
	out := make([]any, len(members))
	for i, member := range members {
		out[i] = member
	}

	return out
}

// SetKeys implements [segmentadmin.Store].
func (s *Store) SetKeys(ctx context.Context, keys []string) (int64, error) {
	pipe := s.client.Pipeline()
	sets := make([]*redis.BoolCmd, len(keys))

	for i, key := range keys {
		sets[i] = pipe.SetNX(ctx, key, "1", 0)
	}

	//nolint:errcheck // per-command errors are inspected on each BoolCmd below
	_, _ = pipe.Exec(ctx)

	var (
		created  int64
		firstErr error
	)

	for _, one := range sets {
		ok, err := one.Result()
		if err != nil {
			if firstErr == nil {
				firstErr = storeErr("SET", err)
			}

			continue
		}

		if ok {
			created++
		}
	}

	return created, firstErr
}

// Lock implements [segmentadmin.Store].
func (s *Store) Lock(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	held, err := s.lock.Run(ctx, s.client, []string{key}, token, ttl.Milliseconds()).Int64()
	if err != nil {
		return false, storeErr("EVAL", err)
	}

	return held == 1, nil
}

// Renew implements [segmentadmin.Store].
func (s *Store) Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	held, err := s.renew.Run(ctx, s.client, []string{key}, token, ttl.Milliseconds()).Int64()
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
	ctx context.Context, stage *segmentadmin.Stage,
) (int64, segmentadmin.StageResult, error) {
	args := append(
		[]any{
			stage.Token,
			stage.TTL.Milliseconds(),
			segmentadmin.ScriptFlag(stage.First),
			stage.LockTTL.Milliseconds(),
		},
		toAny(stage.Members)...)

	added, err := s.stage.Run(ctx, s.client, []string{stage.Lock, stage.Tmp}, args...).Int64()
	if err != nil {
		return 0, segmentadmin.Staged, storeErr("EVAL", err)
	}

	adds, result := segmentadmin.StageOf(added)

	return adds, result, nil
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
	removed, err := deleteKeys(ctx, s.client, keys, false)
	if !isUnknownCommand(err) {
		return removed, false, err
	}

	removed, err = deleteKeys(ctx, s.client, keys, true)

	return removed, true, err
}

// deleteKeys removes the keys in one pipeline: on a single node many keys to a command, on a cluster one command for
// each key (they lie in different slots).
func deleteKeys(ctx context.Context, client redis.UniversalClient, keys []string, del bool) (int64, error) {
	size := unlinkBatch
	if _, cluster := client.(*redis.ClusterClient); cluster {
		size = 1
	}

	pipe := client.Pipeline()
	cmds := make([]*redis.IntCmd, 0, len(keys)/size+1)

	for batch := range slices.Chunk(keys, size) {
		if del {
			cmds = append(cmds, pipe.Del(ctx, batch...))
		} else {
			cmds = append(cmds, pipe.Unlink(ctx, batch...))
		}
	}

	//nolint:errcheck // each pipelined command error is inspected individually below
	//nolint:errcheck // per-command errors are inspected on each BoolCmd below
	_, _ = pipe.Exec(ctx) // each command has its own result

	var (
		removed  int64
		firstErr error
	)

	// every reply is read: the keys of a command that worked are gone even when another command failed
	for _, cmd := range cmds {
		count, err := cmd.Result()
		if err != nil {
			if firstErr == nil {
				firstErr = storeErr("UNLINK", err)
			}

			continue
		}

		removed += count
	}

	return removed, firstErr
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

// CountKeys implements [segmentadmin.Store]. An interrupted scan is counted again from the start.
func (s *Store) CountKeys(ctx context.Context, prefix string, limit int) (int, bool, error) {
	var counter *segmentadmin.KeyCounter

	err := segment.ReadScan(ctx, func() error {
		counter = segmentadmin.NewKeyCounter(limit)

		return s.EachKey(ctx, prefix, func(keys []string) error {
			if counter.Add(keys) {
				return errCounted
			}

			return nil
		})
	})
	if err != nil && !errors.Is(err, errCounted) {
		return counter.Count(), counter.More(), err
	}

	return counter.Count(), counter.More(), nil
}

// EachKey implements [segmentadmin.Store]. The masters of a cluster are read at the same time, in goroutines of the
// client library, and visit is called by one of them at a time. The first error ends the call: it cancels the scan of
// the others, visit is not called after it, and that first error is returned once, after every node has ended. A panic
// (of visit or of the client) is that error, wrapping [panicguard.ErrPanic] and naming the node, never the value of
// the panic: no caller could recover a panic of a goroutine of the library, and a single node behaves the same.
func (s *Store) EachKey(ctx context.Context, prefix string, visit func(keys []string) error) error {
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	run := &keyScan{cancel: cancel}

	each := func(_ context.Context, node *redis.Client) error {
		name := "scan of node " + node.Options().Addr

		var scanErr error

		panicErr := panicguard.Call(scanCtx, name, func() {
			scanErr = scanRedis(scanCtx, node, prefix, func(keys []string) error {
				return run.visit(scanCtx, name, visit, keys)
			})
		})
		if panicErr != nil {
			scanErr = panicErr
		}

		if scanErr != nil {
			run.fail(scanErr)
		}

		return scanErr
	}

	var err error

	switch client := s.client.(type) {
	case *redis.ClusterClient:
		// the topology is loaded (by ClusterSlots, code of the caller) before any node is scanned: a panic there is the
		// error of the call too
		panicErr := panicguard.Call(scanCtx, "discovery of the masters", func() {
			view := func(ctx context.Context) (string, error) { return slotView(ctx, client) }
			err = segmentadmin.ScanSlots(scanCtx, view, func() error {
				// an error of a node is the error of the scan, not the echo of the cancel of the others
				return run.result(client.ForEachMaster(scanCtx, each))
			})
		})
		if panicErr != nil {
			run.fail(panicErr)
		}
	case *redis.Client:
		err = each(scanCtx, client)
	default:
		return fmt.Errorf("%w: %T", ErrUnsupportedClient, s.client)
	}

	return run.result(err)
}

// slotView is who serves which slots, as the masters say themselves, see [segmentadmin.SlotMap]. A view that is not
// whole asks the client to learn the owners again, which it does beside this call.
func slotView(ctx context.Context, client *redis.ClusterClient) (string, error) {
	var (
		slots segmentadmin.SlotMap
		mu    sync.Mutex
	)

	err := client.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
		var replyErr error

		name := node.Options().Addr

		panicErr := panicguard.Call(ctx, "slots of node "+name, func() {
			var reply string

			reply, replyErr = node.ClusterNodes(ctx).Result()

			mu.Lock()
			defer mu.Unlock()

			slots.Add(name, reply)
		})
		if panicErr != nil {
			return fmt.Errorf("slots of the cluster: %w", panicErr)
		}

		if replyErr != nil {
			return storeErr("CLUSTER NODES", replyErr)
		}

		return nil
	})
	if err != nil {
		return "", fmt.Errorf("slots of the cluster: %w", err)
	}

	view, err := slots.View()
	if err != nil {
		client.ReloadState(ctx)

		return "", fmt.Errorf("slots of the cluster: %w", err)
	}

	return view, nil
}

// fail keeps the first error and stops the others: what they report after it is its echo.
func (k *keyScan) fail(err error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	k.failLocked(err)
}

func (k *keyScan) failLocked(err error) {
	if k.first == nil {
		k.first = err

		k.cancel()
	}
}

// visit calls the visit of the caller, one master at a time. The error of visit (and its panic, which is that error
// too) is kept before the lock is let go: another master that takes the lock next must see it, or it would call visit
// again after the failure.
func (k *keyScan) visit(ctx context.Context, name string, visit func(keys []string) error, keys []string) error {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.first != nil {
		return k.first
	}

	var visitErr error

	panicErr := panicguard.Call(ctx, name, func() { visitErr = visit(keys) })
	if panicErr != nil {
		visitErr = panicErr
	}

	if visitErr != nil {
		k.failLocked(visitErr)
	}

	return visitErr
}

// result is the first error, or the one the call ended with.
func (k *keyScan) result(err error) error {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.first != nil {
		return k.first
	}

	return err
}

// scanRedis reads the keys of one node, all pages on one connection of it.
func scanRedis(ctx context.Context, node *redis.Client, prefix string, visit func(keys []string) error) error {
	conn := node.Conn()

	//nolint:errcheck // best-effort return of the connection
	defer func() { _ = conn.Close() }()

	var cursor uint64

	for pages := 0; ; pages++ {
		keys, next, err := conn.Scan(ctx, cursor, segmentadmin.ScanPattern(prefix), segmentadmin.WriterScanCount).
			Result()
		if err != nil {
			return scanErr(ctx, pages, false, "SCAN", err)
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

func pagerOf(client redis.Cmdable) pager {
	return func(ctx context.Context, key string, cursor uint64) ([]string, uint64, error) {
		return client.SScan(ctx, key, cursor, "", segmentadmin.WriterScanCount).Result()
	}
}

// EachMember implements [segmentadmin.Store].
func (s *Store) EachMember(ctx context.Context, key string, visit func(members []string) error) error {
	page, release, err := s.scanConnOf(ctx, key)
	if err != nil {
		return err
	}

	defer release()

	var cursor uint64

	for pages := 0; ; pages++ {
		members, next, pageErr := page(ctx, key, cursor)
		if pageErr != nil {
			return scanErr(ctx, pages, s.moved(ctx, pageErr), "SSCAN", pageErr)
		}

		if len(members) > 0 { // a missing set has no page
			err = visit(members)
			if err != nil {
				return err
			}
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

// ApplySet implements [segmentadmin.Store]: the batches go out in one pipeline of EVALSHA, and a script that the
// server does not know yet is sent whole (NOSCRIPT means the command did not run), which also makes the server keep it.
func (s *Store) ApplySet(ctx context.Context, apply *segmentadmin.Apply) (int64, bool, error) {
	keys := []string{apply.Lock, apply.Key}

	batches := apply.Steps()
	args := make([][]any, len(batches))

	for i, batch := range batches {
		args[i] = append(
			[]any{apply.Token, apply.TTL.Milliseconds(), segmentadmin.ScriptVerb(apply.Remove)}, toAny(batch)...)
	}

	pending := make([]int, len(args))
	for i := range pending {
		pending[i] = i
	}

	total := &applyTotals{held: true}

	for attempt := range 2 {
		var err error

		pending, err = s.applyPipe(ctx, keys, args, pending, total, attempt == 0)
		if err != nil || len(pending) == 0 {
			return total.changed, total.held, err
		}
	}

	return total.changed, total.held, storeErr("EVALSHA", errNoScript)
}

// WriteMeta implements [segmentadmin.Store]: the lock is checked in the script of the write.
func (s *Store) WriteMeta(
	ctx context.Context, guard *segmentadmin.Guard, key string, meta *segmentadmin.MetaWrite,
) (int64, error) {
	lock, token, err := guard.Script(key)
	if err != nil {
		return 0, fmt.Errorf("write the metadata: %w", err)
	}

	keys := []string{lock, key}
	if meta.CountKey != "" {
		keys = append(keys, meta.CountKey)
	}

	var formatArg, maxIDArg string
	if meta.Format > 0 {
		formatArg = strconv.Itoa(meta.Format)
	}

	if meta.MaxIDBytes > 0 {
		maxIDArg = strconv.Itoa(meta.MaxIDBytes)
	}

	version, err := s.meta.Run(ctx, s.client, keys, token, meta.UpdatedAt, meta.Layout, meta.Mode, meta.Members,
		segmentadmin.ScriptFlag(meta.HasMembers), meta.ClearPending, segmentadmin.ScriptFlag(meta.VersionOnly),
		meta.Epoch, formatArg, meta.Normalize, maxIDArg, meta.Writer).Int64()
	if err != nil {
		return 0, storeErr("EVAL", err)
	}

	if version == segmentadmin.MetaUnsupportedFormat {
		return 0, segmentadmin.ErrUnsupportedFormat
	}

	if version < 0 {
		return 0, segmentadmin.ErrNotHeld
	}

	return version, nil
}

// SetPending implements [segmentadmin.Store].
func (s *Store) SetPending(ctx context.Context, guard *segmentadmin.Guard, key, id string) (string, error) {
	lock, token, err := guard.Script(key)
	if err != nil {
		return "", fmt.Errorf("mark pending: %w", err)
	}

	reply, err := s.setpend.Run(ctx, s.client, []string{lock, key}, token, id).Slice()
	if err != nil {
		return "", storeErr("EVAL", err)
	}

	if len(reply) != pairLen {
		return "", storeErr("EVAL", errBadReply)
	}

	ok, isInt := reply[0].(int64)
	previous, isText := reply[1].(string)

	if !isInt || !isText {
		return "", storeErr("EVAL", errBadReply)
	}

	if ok == segmentadmin.MetaUnsupportedFormat {
		return "", segmentadmin.ErrUnsupportedFormat
	}

	if ok != 1 {
		return "", segmentadmin.ErrNotHeld
	}

	return previous, nil
}

// ClearPending implements [segmentadmin.Store].
func (s *Store) ClearPending(ctx context.Context, guard *segmentadmin.Guard, key, id string) error {
	lock, token, err := guard.Script(key)
	if err != nil {
		return fmt.Errorf("clear pending: %w", err)
	}

	cleared, err := s.unpend.Run(ctx, s.client, []string{lock, key}, token, id).Int64()
	if err != nil {
		return storeErr("EVAL", err)
	}

	if cleared < 0 {
		return segmentadmin.ErrNotHeld
	}

	return nil
}

// Announce implements [segmentadmin.Store].
func (s *Store) Announce(ctx context.Context, guard *segmentadmin.Guard, key, value string) error {
	lock, token, err := guard.Script(key)
	if err != nil {
		return fmt.Errorf("announce: %w", err)
	}

	done, err := s.announce.Run(ctx, s.client, []string{lock, key}, token, value).Int64()
	if err != nil {
		return storeErr("EVAL", err)
	}

	if done < 0 {
		return segmentadmin.ErrNotHeld
	}

	return nil
}

// scanConnOf returns the pages of one scan of the set of key, all on one connection, and what gives it back: a cursor
// only means something to the server that returned it. A client that is neither a node nor a cluster is used as it is.
func (s *Store) scanConnOf(ctx context.Context, key string) (pager, func(), error) {
	var node *redis.Client

	switch client := s.client.(type) {
	case *redis.ClusterClient:
		primary, err := client.MasterForKey(ctx, key)
		if err != nil {
			return nil, nil, storeErr("SSCAN", err)
		}

		node = primary
	case *redis.Client:
		node = client
	default:
		return pagerOf(s.client), func() {}, nil
	}

	conn := node.Conn()

	//nolint:errcheck // best-effort return of the connection
	return pagerOf(conn), func() { _ = conn.Close() }, nil
}

// moved tells whether the store redirected a page, and asks a cluster client to learn the new owners of the slots.
func (s *Store) moved(ctx context.Context, err error) bool {
	moved := redis.HasErrorPrefix(err, "MOVED")

	if cluster, ok := s.client.(*redis.ClusterClient); ok && moved {
		cluster.ReloadState(ctx)
	}

	return moved || redis.HasErrorPrefix(err, "ASK")
}

// applyPipe sends the pending batches in one pipeline and adds up what each one changed, also of the batches that
// ran before one failed. It returns the batches that the server did not run for want of the script.
func (s *Store) applyPipe(
	ctx context.Context, keys []string, args [][]any, pending []int, total *applyTotals, first bool,
) ([]int, error) {
	pipe := s.client.Pipeline()
	cmds := make([]*redis.Cmd, len(pending))

	for i, at := range pending {
		if first {
			cmds[i] = pipe.EvalSha(ctx, s.apply.Hash(), keys, args[at]...)
		} else {
			cmds[i] = pipe.Eval(ctx, applyScriptText, keys, args[at]...) // the server keeps the script from here on
		}
	}

	//nolint:errcheck // each pipelined command error is inspected individually below
	//nolint:errcheck // per-command errors are inspected on each BoolCmd below
	_, _ = pipe.Exec(ctx) // each command has its own result

	var (
		missing  []int
		firstErr error
	)

	for i, cmd := range cmds {
		count, err := cmd.Int64()

		switch {
		case redis.HasErrorPrefix(err, "NOSCRIPT"):
			missing = append(missing, pending[i])
		case err != nil:
			if firstErr == nil {
				firstErr = storeErr("EVALSHA", err)
			}
		case count < 0:
			total.held = false
		default:
			total.changed += count
		}
	}

	if firstErr != nil {
		return nil, firstErr
	}

	return missing, nil
}
