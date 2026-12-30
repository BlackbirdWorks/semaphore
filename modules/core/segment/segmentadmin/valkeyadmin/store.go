package valkeyadmin

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

const (
	// learnTries bounds the search for a key in a slot that no scanned master serves. The hash tags up to it reach
	// every slot.
	learnTries = 1 << 17
	// scriptArgs is how many arguments the apply script takes before the members.
	scriptArgs = 3
	// stageArgs is how many arguments the stage script takes before the members.
	stageArgs = 4
)

// pairLen is the length of the reply of the set-pending script: a status and the replaced id.
const pairLen = 2

// unlinkBatch is how many keys one UNLINK or DEL carries on a client that is not a cluster.
const unlinkBatch = 1000

var _ segmentadmin.Store = (*Store)(nil)

// errBadReply is a reply that is not the shape of the script.
var errBadReply = errors.New("unexpected reply")

// errCounted stops the scan of CountKeys when its counter is full.
var errCounted = errors.New("counted")

// Store is a [segmentadmin.Store] over valkey-go: a single node, a sentinel set or a cluster.
type Store struct {
	client   valkey.Client
	stage    *valkey.Lua
	commit   *valkey.Lua
	renew    *valkey.Lua
	unlock   *valkey.Lua
	lock     *valkey.Lua
	claim    *valkey.Lua
	meta     *valkey.Lua
	unpend   *valkey.Lua
	setpend  *valkey.Lua
	announce *valkey.Lua
	apply    *valkey.Lua
}

// masterNode is a master of the cluster, by the address that names it in an error.
type masterNode struct {
	client valkey.Client
	name   string
}

// New returns a [segmentadmin.Store] over a valkey-go client. Close closes the client.
func New(client valkey.Client) *Store {
	return &Store{
		client:   client,
		stage:    valkey.NewLuaScript(segmentadmin.StageScript),
		commit:   valkey.NewLuaScript(segmentadmin.CommitScript),
		unlock:   valkey.NewLuaScript(segmentadmin.UnlockScript),
		lock:     valkey.NewLuaScript(segmentadmin.LockScript),
		renew:    valkey.NewLuaScript(segmentadmin.RenewScript),
		claim:    valkey.NewLuaScript(segmentadmin.ClaimScript),
		meta:     valkey.NewLuaScript(segmentadmin.MetaScript),
		unpend:   valkey.NewLuaScript(segmentadmin.ClearPendingScript),
		setpend:  valkey.NewLuaScript(segmentadmin.SetPendingScript),
		announce: valkey.NewLuaScript(segmentadmin.AnnounceScript),
		apply:    valkey.NewLuaScript(segmentadmin.ApplyScript, valkey.WithLoadSHA1(true)),
	}
}

// storeErr classes an error of a store command (see [segmentadmin.StoreErr]); the text is the one of the class.
func storeErr(command string, err error) error {
	return fmt.Errorf("valkey admin: %w", segmentadmin.StoreErr(command, err, ReplyText(err)))
}

// scanErr is the failure of a page of a scan, see [segmentadmin.Interrupted].
func scanErr(ctx context.Context, pages int, redirected bool, command string, err error) error {
	if !segmentadmin.Interrupted(ctx, pages, redirected || segmentadmin.Lost(err)) {
		return storeErr(command, err)
	}

	return fmt.Errorf("%w: %w", segment.ErrScanInterrupted, storeErr(command, err))
}

// ReplyText is the text of the error reply of the store in err, found through any wrap of the step that failed, as
// [segmentadmin.StoreErr] reads it. It is "" for an error that is no reply (a dial or a deadline failure), whatever its
// text.
func ReplyText(err error) string {
	reply, replied := valkeyerr.Reply(err)
	if !replied {
		return ""
	}

	return reply.Error()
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

// SetKeys implements [segmentadmin.Store].
func (s *Store) SetKeys(ctx context.Context, keys []string) (int64, error) {
	cmds := make(valkey.Commands, len(keys))
	for i, key := range keys {
		cmds[i] = s.client.B().Set().Key(key).Value("1").Nx().Build()
	}

	var (
		created  int64
		firstErr error
	)

	for _, one := range s.client.DoMulti(ctx, cmds...) {
		msg, err := one.ToMessage()
		if err != nil && !valkeyerr.IsNil(err) {
			if firstErr == nil {
				firstErr = storeErr("SET", err)
			}

			continue
		}

		if err == nil && !msg.IsNil() {
			created++
		}
	}

	return created, firstErr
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

// Renew implements [segmentadmin.Store].
func (s *Store) Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	args := []string{token, strconv.FormatInt(ttl.Milliseconds(), 10)}

	held, err := s.renew.Exec(ctx, s.client, []string{key}, args).AsInt64()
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
	ctx context.Context, stage *segmentadmin.Stage,
) (int64, segmentadmin.StageResult, error) {
	args := make([]string, 0, len(stage.Members)+stageArgs)
	args = append(args, stage.Token, strconv.FormatInt(stage.TTL.Milliseconds(), 10),
		segmentadmin.ScriptFlag(stage.First), strconv.FormatInt(stage.LockTTL.Milliseconds(), 10))
	args = append(args, stage.Members...)

	added, err := s.stage.Exec(ctx, s.client, []string{stage.Lock, stage.Tmp}, args).AsInt64()
	if err != nil {
		return 0, segmentadmin.Staged, storeErr("EVAL", err)
	}

	adds, result := segmentadmin.StageOf(added)

	return adds, result, nil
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
	reply, ok := errors.AsType[*valkey.ValkeyError](err)
	if !ok || reply.IsNil() {
		return false
	}

	text := strings.TrimPrefix(reply.Error(), "ERR ")

	return strings.HasPrefix(text, "unknown command")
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
// each key (they lie in different slots), which the client sends to the nodes at once.
func deleteKeys(ctx context.Context, client valkey.Client, keys []string, del bool) (int64, error) {
	size := unlinkBatch
	if client.Mode() == valkey.ClientModeCluster {
		size = 1
	}

	cmds := make(valkey.Commands, 0, len(keys)/size+1)

	for batch := range slices.Chunk(keys, size) {
		if del {
			cmds = append(cmds, client.B().Del().Key(batch...).Build())
		} else {
			cmds = append(cmds, client.B().Unlink().Key(batch...).Build())
		}
	}

	var (
		removed  int64
		firstErr error
	)

	cmdName := "UNLINK"
	if del {
		cmdName = "DEL"
	}

	// every reply is read: the keys of a command that worked are gone even when another command failed
	for _, res := range client.DoMulti(ctx, cmds...) {
		count, err := res.AsInt64()
		if err != nil {
			if firstErr == nil {
				firstErr = storeErr(cmdName, err)
			}

			continue
		}

		removed += count
	}

	return removed, firstErr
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
	if valkeyerr.IsNil(err) {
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

// EachKey implements [segmentadmin.Store]. The masters of a cluster are read at the same time (at most
// [segmentadmin.MaxScanConcurrency] of them); visit is called by this goroutine only, one page after the other.
//
// The first error ends the call: an error of one node, or of visit, cancels the scan of the others, and that first
// error is returned once, after every worker has ended. A page that was already on its way when the cancel happened is
// dropped: visit is not called after the call has seen the cancel (best effort: a call that began before it ends).
// A panic (of visit or of the client) is an error wrapping [panicguard.ErrPanic] and naming the work, never the value
// of the panic, for a single node and a cluster alike.
func (s *Store) EachKey(ctx context.Context, prefix string, userVisit func(keys []string) error) error {
	visit := guarded(ctx, userVisit)

	var nodes []masterNode

	// the client is called outside the workers too, for the roles of the nodes and for the scan of a single node: a
	// panic of it is the error of the call there as well
	err := guardedCall(ctx, "roles of the nodes", func() error {
		var rolesErr error

		nodes, rolesErr = s.masters(ctx)

		return rolesErr
	})
	if err != nil {
		return err
	}

	if s.client.Mode() != valkey.ClientModeCluster {
		return scanNodes(ctx, nodes, prefix, visit)
	}

	view := func(ctx context.Context) (string, error) { return s.slotView(ctx, nodes, prefix) }

	err = segmentadmin.ScanSlots(ctx, view, func() error { return scanNodes(ctx, nodes, prefix, visit) })
	if err != nil {
		return fmt.Errorf("scan the cluster: %w", err)
	}

	return nil
}

// scanNodes reads the keys of every node.
func scanNodes(
	ctx context.Context, nodes []masterNode, prefix string, visit func(keys []string) error,
) error {
	var err error

	if len(nodes) == 1 {
		name := "scan of node " + nodes[0].name

		return guardedCall(ctx, name, func() error {
			return scanNode(ctx, nodes[0].client, name, prefix, visit)
		})
	}

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		pages   = make(chan []string)
		workers sync.WaitGroup
		once    sync.Once
		first   error
		gate    = make(chan struct{}, segmentadmin.MaxScanConcurrency)
	)

	// fail keeps the first error, whoever meets it, and stops the others: what they report after it is its echo
	fail := func(err error) {
		once.Do(func() {
			first = err

			cancel()
		})
	}

	for _, node := range nodes {
		workers.Go(func() {
			gate <- struct{}{}

			defer func() { <-gate }()

			var scanErr error

			// a panic of the client in this goroutine would end the process, which may be the host of the writer SDK:
			// it is the error of the scan, and the other nodes are stopped like for any other error
			panicErr := panicguard.Call(scanCtx, "scan of node "+node.name, func() {
				scanErr = scanNode(scanCtx, node.client, "scan of node "+node.name, prefix, func(keys []string) error {
					select {
					case pages <- keys:
						return nil
					case <-scanCtx.Done():
						return fmt.Errorf("scan stopped: %w", scanCtx.Err())
					}
				})
			})
			if panicErr != nil {
				scanErr = panicErr
			}

			if scanErr != nil {
				fail(scanErr)
			}
		})
	}

	go func() {
		workers.Wait()
		close(pages)
	}()

	for page := range pages {
		if scanCtx.Err() != nil {
			// a page that the call will not visit: a stop by the caller must not read as a complete scan
			fail(fmt.Errorf("scan stopped: %w", context.Cause(scanCtx)))

			continue // drain: the workers end at the cancel
		}

		err = visit(page)
		if err != nil {
			fail(err)
		}
	}

	return first
}

// guarded is visit with its panic turned into an error: visit is the code of the caller, and no panic of it may leave a
// scan half done.
func guarded(ctx context.Context, visit func(keys []string) error) func(keys []string) error {
	return func(keys []string) error {
		var visitErr error

		panicErr := panicguard.Call(ctx, "visit of keys", func() { visitErr = visit(keys) })
		if panicErr != nil {
			return fmt.Errorf("visit keys: %w", panicErr)
		}

		return visitErr
	}
}

// guardedCall is call with its panic turned into an error wrapping [panicguard.ErrPanic] that names the work.
func guardedCall(ctx context.Context, name string, call func() error) error {
	var callErr error

	panicErr := panicguard.Call(ctx, name, func() { callErr = call() })
	if panicErr != nil {
		return fmt.Errorf("valkey admin call: %w", panicErr)
	}

	return callErr
}

// scanNode reads the keys of one node, all pages on one connection of it. A panic of the client is an error that
// wraps [panicguard.ErrPanic] and names the work: it is caught while the connection is held, which then goes back.
func scanNode(
	ctx context.Context, node valkey.Client, name, prefix string, visit func(keys []string) error,
) error {
	err := onDedicated(ctx, node, func(conn valkey.DedicatedClient) error {
		return guardedCall(ctx, name, func() error { return scanPages(ctx, conn, prefix, visit) })
	})
	if err != nil {
		return fmt.Errorf("valkey admin: %w", err)
	}

	return nil
}

// onDedicated runs use on a connection of client that is taken for it, and gives up when ctx ends before there is
// one: the client takes no context for that and waits while its blocking pool is full. A connection that arrives after
// ctx ended goes back to the pool. use runs on the goroutine of the caller, and the connection is back when this
// returns. A panic of the client in the take is the error of the call.
func onDedicated(
	ctx context.Context, client valkey.Client, use func(conn valkey.DedicatedClient) error,
) (useErr error) {
	var (
		taken    = make(chan valkey.DedicatedClient)
		done     = make(chan struct{})
		returned = make(chan error, 1)
	)

	go func() {
		var takeErr error

		panicErr := panicguard.Call(ctx, "scan connection", func() {
			takeErr = client.Dedicated(func(conn valkey.DedicatedClient) error {
				select {
				case taken <- conn:
					<-done
				case <-ctx.Done():
				}

				return nil
			})
		})

		returned <- errors.Join(takeErr, panicErr)
	}()

	select {
	case conn := <-taken:
		// deferred: the connection goes back also when use panics
		defer func() {
			close(done)

			useErr = errors.Join(useErr, <-returned)
		}()

		return use(conn)
	case err := <-returned:
		// ctx ended as the connection arrived, or the client failed or panicked
		return storeErr("SCAN", cmp.Or(err, ctx.Err()))
	case <-ctx.Done():
		return storeErr("SCAN", ctx.Err())
	}
}

// scanPages reads the keys of the node of conn, page by page.
func scanPages(
	ctx context.Context, conn valkey.DedicatedClient, prefix string, visit func(keys []string) error,
) error {
	var cursor uint64

	for pages := 0; ; pages++ {
		entry, err := conn.Do(
			ctx,
			conn.B().
				Scan().
				Cursor(cursor).
				Match(segmentadmin.ScanPattern(prefix)).
				Count(segmentadmin.WriterScanCount).
				Build(),
		).AsScanEntry()
		if err != nil {
			return scanErr(ctx, pages, false, "SCAN", err)
		}

		if len(entry.Elements) > 0 { // a missing set has no page
			err = visit(entry.Elements)
			if err != nil {
				return err
			}
		}

		cursor = entry.Cursor
		if cursor == 0 {
			return nil
		}
	}
}

// EachMember implements [segmentadmin.Store].
func (s *Store) EachMember(ctx context.Context, key string, visit func(members []string) error) error {
	var (
		pages   int
		pageErr error
	)

	// a dedicated connection follows no redirect and is never opened again, so the cursor stays with its server
	err := onDedicated(ctx, s.client, func(conn valkey.DedicatedClient) error {
		var cursor uint64

		for ; ; pages++ {
			entry, doErr := conn.Do(
				ctx, conn.B().Sscan().Key(key).Cursor(cursor).Count(segmentadmin.WriterScanCount).Build(),
			).AsScanEntry()
			if doErr != nil {
				pageErr = doErr

				break
			}

			if len(entry.Elements) > 0 { // a missing set has no page
				visitErr := visit(entry.Elements)
				if visitErr != nil {
					return visitErr
				}
			}

			cursor = entry.Cursor
			if cursor == 0 {
				break
			}
		}

		return nil
	})
	if pageErr != nil {
		// the connection is back: the command of moved may need the place that it had in the pool
		return scanErr(ctx, pages, s.moved(ctx, key, pageErr), "SSCAN", pageErr)
	}

	return err
}

// Fields implements [segmentadmin.Store].
func (s *Store) Fields(ctx context.Context, key string) ([]segmentadmin.Field, bool, error) {
	all, err := s.client.Do(ctx, s.client.B().Hgetall().Key(key).Build()).AsStrMap()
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
	batches := apply.Steps()

	execs := make([]valkey.LuaExec, len(batches))
	ttl := strconv.FormatInt(apply.TTL.Milliseconds(), 10)

	for i, batch := range batches {
		args := make([]string, 0, len(batch)+scriptArgs)
		args = append(args, apply.Token, ttl, segmentadmin.ScriptVerb(apply.Remove))
		args = append(args, batch...)
		execs[i] = valkey.LuaExec{Keys: []string{apply.Lock, apply.Key}, Args: args}
	}

	var (
		changed int64
		held    = true
	)

	var firstErr error

	for _, one := range s.apply.ExecMulti(ctx, s.client, execs...) {
		count, err := one.AsInt64()

		switch {
		case err != nil:
			if firstErr == nil {
				firstErr = storeErr("EVALSHA", err)
			}
		case count < 0:
			held = false
		default:
			changed += count
		}
	}

	return changed, held, firstErr
}

// WriteMeta implements [segmentadmin.Store]: the lock is checked in the script of the write.
func (s *Store) WriteMeta(
	ctx context.Context, guard *segmentadmin.Guard, key string, meta *segmentadmin.MetaWrite,
) (int64, error) {
	lock, token, err := guard.Script(key)
	if err != nil {
		return 0, fmt.Errorf("write the metadata: %w", err)
	}

	var formatArg, maxIDArg string
	if meta.Format > 0 {
		formatArg = strconv.Itoa(meta.Format)
	}

	if meta.MaxIDBytes > 0 {
		maxIDArg = strconv.Itoa(meta.MaxIDBytes)
	}

	args := []string{
		token,
		meta.UpdatedAt,
		meta.Layout,
		meta.Mode,
		strconv.FormatInt(meta.Members, 10),
		segmentadmin.ScriptFlag(meta.HasMembers),
		meta.ClearPending,
		segmentadmin.ScriptFlag(meta.VersionOnly),
		meta.Epoch,
		formatArg,
		meta.Normalize,
		maxIDArg,
		meta.Writer,
	}

	keys := []string{lock, key}
	if meta.CountKey != "" {
		keys = append(keys, meta.CountKey)
	}

	version, err := s.meta.Exec(ctx, s.client, keys, args).AsInt64()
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

	reply, err := s.setpend.Exec(ctx, s.client, []string{lock, key}, []string{token, id}).ToArray()
	if err != nil {
		return "", storeErr("EVAL", err)
	}

	if len(reply) != pairLen {
		return "", storeErr("EVAL", errBadReply)
	}

	ok, err := reply[0].AsInt64()
	if err != nil {
		return "", storeErr("EVAL", err)
	}

	if ok == segmentadmin.MetaUnsupportedFormat {
		return "", segmentadmin.ErrUnsupportedFormat
	}

	if ok != 1 {
		return "", segmentadmin.ErrNotHeld
	}

	previous, err := reply[1].ToString()
	if err != nil {
		return "", storeErr("EVAL", err)
	}

	return previous, nil
}

// ClearPending implements [segmentadmin.Store].
func (s *Store) ClearPending(ctx context.Context, guard *segmentadmin.Guard, key, id string) error {
	lock, token, err := guard.Script(key)
	if err != nil {
		return fmt.Errorf("clear pending: %w", err)
	}

	cleared, err := s.unpend.Exec(ctx, s.client, []string{lock, key}, []string{token, id}).AsInt64()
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

	done, err := s.announce.Exec(ctx, s.client, []string{lock, key}, []string{token, value}).AsInt64()
	if err != nil {
		return storeErr("EVAL", err)
	}

	if done < 0 {
		return segmentadmin.ErrNotHeld
	}

	return nil
}

// moved tells whether the store redirected a page of the set of key. A dedicated connection does not learn the new
// owner of a slot, the client does so for a command that it routes itself: one is sent, and its reply is not used.
func (s *Store) moved(ctx context.Context, key string, err error) bool {
	reply, ok := valkeyerr.Reply(err)
	if !ok {
		return false
	}

	if _, moved := reply.IsMoved(); moved {
		// the next read reports a failure of this one
		s.client.Do(ctx, s.client.B().Sscan().Key(key).Cursor(0).Count(1).Build())

		return true
	}

	_, ask := reply.IsAsk()

	return ask
}

// masters are the nodes that hold keys: the client itself, or every master of a cluster.
func (s *Store) masters(ctx context.Context) ([]masterNode, error) {
	if s.client.Mode() != valkey.ClientModeCluster {
		return []masterNode{{name: "single", client: s.client}}, nil
	}

	var nodes []masterNode

	for addr, node := range s.client.Nodes() {
		role, err := node.Do(ctx, node.B().Role().Build()).ToArray()
		if err != nil {
			return nil, storeErr("ROLE", err)
		}

		if len(role) == 0 {
			return nil, storeErr("ROLE", errBadReply)
		}

		name, err := role[0].ToString()
		if err != nil {
			return nil, storeErr("ROLE", errBadReply)
		}

		if name == "master" {
			nodes = append(nodes, masterNode{name: addr, client: node})
		}
	}

	if len(nodes) == 0 {
		return nil, storeErr("ROLE", errBadReply)
	}

	return nodes, nil
}

// slotView is who serves which slots, as the masters say themselves, see [segmentadmin.SlotMap].
func (s *Store) slotView(ctx context.Context, nodes []masterNode, prefix string) (string, error) {
	var slots segmentadmin.SlotMap

	// a prefix with a hash tag keeps every one of its keys in one slot: only its owner has to be scanned
	err := guardedCall(ctx, "slot of the prefix", func() error {
		slot := s.slotOf(prefix)
		if s.slotOf(prefix+"{0}") == slot && s.slotOf(prefix+"{1}") == slot {
			slots.Need(slot)
		}

		return nil
	})
	if err != nil {
		return "", err
	}

	for _, node := range nodes {
		err = guardedCall(ctx, "slots of node "+node.name, func() error {
			reply, replyErr := node.client.Do(ctx, node.client.B().ClusterNodes().Build()).ToString()
			if replyErr != nil {
				return storeErr("CLUSTER NODES", replyErr)
			}

			slots.Add(node.name, reply)

			return nil
		})
		if err != nil {
			return "", err
		}
	}

	view, viewErr := slots.View()
	if viewErr == nil {
		return view, nil
	}

	// only a slot that no scanned master serves is one to learn: a slot that migrates alone leaves nothing to ask
	if !slots.Whole() {
		learnErr := guardedCall(ctx, "learning the slots", func() error {
			s.learn(ctx, &slots, prefix)

			return nil
		})
		if learnErr != nil {
			return "", learnErr
		}
	}

	return "", fmt.Errorf("slots of the cluster: %w", viewErr)
}

func (s *Store) slotOf(key string) int {
	cmd := s.client.B().Exists().Key(key).Build()

	return int(cmd.Slot())
}

// learn makes the client learn a master that it does not know yet (a replica that was promoted), which a SCAN never
// does: it asks for a key under the prefix in a slot that no scanned master serves, and the redirect tells the client
// the owner. The reply does not matter.
func (s *Store) learn(ctx context.Context, slots *segmentadmin.SlotMap, prefix string) {
	for i := range learnTries {
		key := prefix
		if i > 0 {
			key += "{" + strconv.Itoa(i) + "}"
		}

		if !slots.Covers(s.slotOf(key)) {
			s.client.Do(ctx, s.client.B().Exists().Key(key).Build())

			return
		}
	}
}
