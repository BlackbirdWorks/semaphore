package valkeysegment

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

const (
	// txOverhead is the commands of a transaction that are not the commands of the lookups: MULTI and EXEC.
	txOverhead = 2
	// maxDetachedPerShard caps concurrent abandoned worker goroutines per cluster shard after a lookup deadline return.
	maxDetachedPerShard = 8
)

// detachedTracker counts workers left behind on a hung shard after a caller returned at its deadline. Healthy lookups
// skip the mutex completely when total is zero.
type detachedTracker struct {
	byShard map[string]int
	total   atomic.Int64
	mu      sync.Mutex
}

// group is the commands of one DoMulti, by index, and whether they run in a transaction.
type group struct {
	shard string
	idx   []int
	tx    bool
}

// groupResult holds the private outcome of one concurrent cluster group so an early deadline return never races.
type groupResult struct {
	panicVal any
	replies  []reply
	settled  atomic.Bool
	txDenied bool
	ran      bool
}

func (d *detachedTracker) saturated(shard string) bool {
	if d.total.Load() == 0 {
		return false
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	return d.byShard[shard] >= maxDetachedPerShard
}

func (d *detachedTracker) acquire(shard string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.byShard == nil {
		d.byShard = make(map[string]int)
	}

	d.byShard[shard]++
	d.total.Add(1)
}

func (d *detachedTracker) release(shard string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.byShard[shard]--
	if d.byShard[shard] <= 0 {
		delete(d.byShard, shard)
	}

	d.total.Add(-1)
}

func (d *detachedTracker) acquireAll(shards []string) {
	if len(shards) == 0 {
		return
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.byShard == nil {
		d.byShard = make(map[string]int)
	}

	for _, shard := range shards {
		d.byShard[shard]++
	}

	d.total.Add(int64(len(shards)))
}

func (d *detachedTracker) releaseAll(shards []string) {
	if len(shards) == 0 {
		return
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	for _, shard := range shards {
		d.byShard[shard]--
		if d.byShard[shard] <= 0 {
			delete(d.byShard, shard)
		}
	}

	d.total.Add(-int64(len(shards)))
}

// commands builds the command of each step.
func (p *Provider) commands(lookups []segment.Lookup, steps []step) []valkey.Completed {
	builder := p.client.B()
	cmds := make([]valkey.Completed, 0, len(steps))

	var ids []string

	for _, each := range steps {
		switch each.kind {
		case kindMembers:
			if each.idx == nil {
				cmds = append(cmds, builder.Smismember().Key(each.cfg.key).Member(lookups[each.first].ID).Build())
			} else {
				ids = idsInto(ids[:0], lookups, each.idx)
				cmds = append(cmds, builder.Smismember().Key(each.cfg.key).Member(ids...).Build())
			}
		case kindSetExists:
			cmds = append(cmds, builder.Exists().Key(each.cfg.key).Build())
		case kindKey:
			cmds = append(cmds, builder.Exists().Key(each.cfg.key+lookups[each.first].ID).Build())
		}
	}

	return cmds
}

// do sends the commands and returns the reply of each and the number of round trips (one for each DoMulti). lone[i]
// is true for a command that needs no transaction because it is atomic by itself and no other command of the call
// must see the same instant: the EXISTS of one member key, and the SMISMEMBER of a set when no EXISTS of its key is
// sent. With Options.Atomic off the commands go in one DoMulti. With it on (the default) they go in MULTI ... EXEC in
// one DoMulti: one flush and one round trip, and the server runs them with nothing in between. A cluster client
// cannot do that: MULTI cannot span slots, and valkey-go panics when one DoMulti mixes a transaction with commands of
// other slots. There the commands of the lone kind go in one plain DoMulti (valkey-go sends it to each node as it
// did before the transaction), and the other commands go in a transaction for each slot, a DoMulti each. The groups
// run at once, at most MaxClusterConcurrency at a time.
func (p *Provider) do(ctx context.Context, cmds []valkey.Completed, lone []bool, useTx bool) ([]reply, int, bool) {
	return p.doWithProgress(ctx, cmds, lone, useTx, nil, nil, true)
}

func (p *Provider) doWithProgress(
	ctx context.Context,
	cmds []valkey.Completed,
	lone []bool,
	useTx bool,
	onGroup func([]int, []reply),
	rebuild func() []valkey.Completed,
	allowShed bool,
) ([]reply, int, bool) {
	out := make([]reply, len(cmds))

	// one group, on the caller's goroutine: no worker, no WaitGroup. DoMulti gets the caller's context as it did in a
	// worker, and a panic goes up to lookup, which answers every lookup Unknown
	if !p.cluster {
		txDenied := p.runSingleGroup(ctx, cmds, nil, useTx, out)
		if onGroup != nil {
			onGroup(nil, out)
		}

		return out, 1, txDenied
	}

	if useTx && noneLoneSameSlot(cmds, lone) {
		if allowShed && p.detached.saturated(p.groupShard(cmds, nil)) {
			p.fillAll(out, nil, context.DeadlineExceeded, false)

			return out, 0, false
		}

		txDenied := p.transaction(ctx, cmds, nil, out, false)
		if onGroup != nil {
			onGroup(nil, out)
		}

		return out, 1, txDenied
	}

	groups := p.clusterGroups(cmds, lone, useTx)
	if len(groups) == 0 {
		return out, 0, false
	}

	if len(groups) == 1 {
		if allowShed && p.detached.saturated(groups[0].shard) {
			p.fillAll(out, groups[0].idx, context.DeadlineExceeded, false)

			return out, 0, false
		}

		txDenied := p.runSingleGroup(ctx, cmds, groups[0].idx, groups[0].tx, out)
		if onGroup != nil {
			onGroup(groups[0].idx, out)
		}

		return out, 1, txDenied
	}

	return p.runClusterGroups(ctx, cmds, groups, out, onGroup, rebuild, allowShed)
}

func (p *Provider) groupShard(cmds []valkey.Completed, idx []int) string {
	table := p.shards.Load()
	if table == nil || len(cmds) == 0 {
		return ""
	}

	first := 0
	if len(idx) > 0 {
		first = idx[0]
	}

	shard, ok := table.shardOf(cmds[first].Slot())
	if !ok {
		return ""
	}

	return shard
}

func (p *Provider) runSingleGroup(
	ctx context.Context,
	cmds []valkey.Completed,
	idx []int,
	useTx bool,
	out []reply,
) bool {
	if useTx {
		return p.transaction(ctx, cmds, idx, out, false)
	}

	p.plain(ctx, cmds, idx, out, false)

	return false
}

func (p *Provider) clusterGroups(cmds []valkey.Completed, lone []bool, useTx bool) []group {
	if !useTx || allLone(lone) {
		if len(cmds) == 0 {
			return nil
		}

		allIdx := make([]int, len(cmds))
		for i := range cmds {
			allIdx[i] = i
		}

		shardGroups := p.byShard(cmds, allIdx)
		if len(shardGroups) == 1 {
			return []group{{idx: nil, shard: p.groupShard(cmds, nil)}}
		}

		groups := make([]group, len(shardGroups))
		for i, shardIdx := range shardGroups {
			groups[i] = group{idx: shardIdx, shard: p.groupShard(cmds, shardIdx)}
		}

		return groups
	}

	return p.groupsOf(cmds, lone)
}

func (p *Provider) runClusterGroups(
	ctx context.Context,
	cmds []valkey.Completed,
	groups []group,
	out []reply,
	onGroup func([]int, []reply),
	rebuild func() []valkey.Completed,
	allowShed bool,
) ([]reply, int, bool) {
	shed, dispatched := p.planClusterDispatch(groups, allowShed)
	if dispatched == 0 {
		for grpIdx := range groups {
			fillGroupErr(out, groups[grpIdx].idx, context.DeadlineExceeded)
		}

		return out, 0, false
	}

	results := make([]groupResult, len(groups))
	doneCh := make(chan int, dispatched)

	var sem chan struct{}
	if dispatched > MaxClusterConcurrency {
		sem = make(chan struct{}, MaxClusterConcurrency)
	}

	for grpIdx := range groups {
		if shed[grpIdx] {
			continue
		}

		p.launchClusterGroup(ctx, cmds, groups[grpIdx], grpIdx, sem, rebuild, &results[grpIdx], doneCh)
	}

	completed := p.awaitClusterGroups(ctx, doneCh, groups, results, shed, dispatched, onGroup)
	txDenied := mergeGroupResults(groups, results, completed, shed, out, ctx.Err())

	return out, dispatched, txDenied
}

func (p *Provider) planClusterDispatch(groups []group, allowShed bool) ([]bool, int) {
	shed := make([]bool, len(groups))
	dispatched := 0

	for grpIdx := range groups {
		if allowShed && p.detached.saturated(groups[grpIdx].shard) {
			shed[grpIdx] = true

			continue
		}

		dispatched++
	}

	return shed, dispatched
}

func (p *Provider) launchClusterGroup(
	ctx context.Context,
	cmds []valkey.Completed,
	grp group,
	grpIdx int,
	sem chan struct{},
	rebuild func() []valkey.Completed,
	dst *groupResult,
	doneCh chan<- int,
) {
	p.inflight.Go(func() {
		defer func() {
			if !dst.settled.CompareAndSwap(false, true) {
				p.detached.release(grp.shard)
			}

			doneCh <- grpIdx
		}()

		if sem != nil {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
		}

		p.execClusterGroup(ctx, cmds, grp, rebuild, dst)
	})
}

func mergeGroupResults(
	groups []group,
	results []groupResult,
	completed []bool,
	shed []bool,
	out []reply,
	ctxErr error,
) bool {
	for grpIdx := range groups {
		if completed[grpIdx] && results[grpIdx].panicVal != nil {
			panic(results[grpIdx].panicVal) // lookup answers every lookup Unknown
		}
	}

	txDenied := false

	for grpIdx := range groups {
		grp := groups[grpIdx]
		if shed[grpIdx] {
			fillGroupErr(out, grp.idx, context.DeadlineExceeded)

			continue
		}

		if !completed[grpIdx] || !results[grpIdx].ran {
			fillGroupErr(out, grp.idx, ctxErr)

			continue
		}

		for n, cmdIdx := range grp.idx {
			out[cmdIdx] = results[grpIdx].replies[n]
		}

		if results[grpIdx].txDenied {
			txDenied = true
		}
	}

	return txDenied
}

func (p *Provider) execClusterGroup(
	ctx context.Context,
	cmds []valkey.Completed,
	grp group,
	rebuild func() []valkey.Completed,
	dst *groupResult,
) {
	local := make([]reply, len(grp.idx))
	attemptCmds := cmds

	var (
		caught any
		denied bool
	)

	for retries := 0; ; retries++ {
		caught, denied = p.runGroupOnce(ctx, attemptCmds, grp, local)
		if caught != nil || rebuild == nil || retries >= maxJoinedDialRetries || !joinedExpiredDial(ctx, local) {
			break
		}

		clear(local)

		attemptCmds = rebuild()
	}

	dst.panicVal = caught
	dst.replies = local
	dst.txDenied = denied
	dst.ran = true
}

func (p *Provider) runGroupOnce(
	ctx context.Context,
	cmds []valkey.Completed,
	grp group,
	local []reply,
) (any, bool) {
	var (
		caught any
		denied bool
	)

	func() {
		defer func() { caught = recover() }()

		if grp.tx {
			denied = p.transaction(ctx, cmds, grp.idx, local, true)

			return
		}

		p.plain(ctx, cmds, grp.idx, local, true)
	}()

	return caught, denied
}

func (p *Provider) awaitClusterGroups(
	ctx context.Context,
	doneCh <-chan int,
	groups []group,
	results []groupResult,
	shed []bool,
	dispatched int,
	onGroup func([]int, []reply),
) []bool {
	completed := make([]bool, len(groups))
	remaining := dispatched

	notify := func(grpIdx int) {
		completed[grpIdx] = true
		remaining--

		if onGroup != nil && results[grpIdx].ran && results[grpIdx].panicVal == nil {
			onGroup(groups[grpIdx].idx, results[grpIdx].replies)
		}
	}

	for remaining > 0 {
		select {
		case grpIdx := <-doneCh:
			notify(grpIdx)
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				// Return healthy group answers immediately at the call deadline even if another shard is stuck.
				drainReadyGroups(doneCh, remaining, notify)
				p.detachUnfinishedGroups(groups, results, completed, shed)

				return completed
			}

			for remaining > 0 {
				notify(<-doneCh)
			}

			return completed
		}
	}

	return completed
}

func (p *Provider) detachUnfinishedGroups(
	groups []group,
	results []groupResult,
	completed []bool,
	shed []bool,
) {
	for grpIdx := range groups {
		if shed[grpIdx] || completed[grpIdx] {
			continue
		}

		p.detached.acquire(groups[grpIdx].shard)

		if !results[grpIdx].settled.CompareAndSwap(false, true) {
			p.detached.release(groups[grpIdx].shard)
		}
	}
}

func drainReadyGroups(doneCh <-chan int, remaining int, notify func(int)) {
	for range remaining {
		select {
		case grpIdx := <-doneCh:
			notify(grpIdx)
		default:
			return
		}
	}
}

func fillGroupErr(out []reply, idx []int, err error) {
	for _, cmdIdx := range idx {
		out[cmdIdx] = reply{err: err}
	}
}

func allLone(lone []bool) bool {
	for _, flag := range lone {
		if !flag {
			return false
		}
	}

	return len(lone) > 0
}

func noneLoneSameSlot(cmds []valkey.Completed, lone []bool) bool {
	if len(cmds) == 0 {
		return false
	}

	slot := cmds[0].Slot()
	for i := range cmds {
		if lone[i] || cmds[i].Slot() != slot {
			return false
		}
	}

	return true
}

// groupsOf splits the commands of a transaction on a cluster into the DoMulti calls of do (any other call is one
// DoMulti, which do sends on the caller's goroutine). A group with a transaction goes to the primary as a
// whole, also with replica reads: valkey-go (v1.0.80, cluster.go _pickMulti) sends a batch with MULTI, which has no
// key slot, to one node and leaves the replica choice to the batches without it.
// TestTransactionGoesToThePrimaryAsAWhole fails if an upgrade changes that.
func (p *Provider) groupsOf(cmds []valkey.Completed, lone []bool) []group {
	var plain, inTx []int

	for i := range cmds {
		if lone[i] {
			plain = append(plain, i)
		} else {
			inTx = append(inTx, i)
		}
	}

	slotGroups := bySlot(cmds, inTx)
	shardGroups := p.byShard(cmds, plain)
	groups := make([]group, 0, len(slotGroups)+len(shardGroups))

	for _, idx := range slotGroups {
		groups = append(groups, group{idx: idx, shard: p.groupShard(cmds, idx), tx: true})
	}

	for _, idx := range shardGroups {
		groups = append(groups, group{idx: idx, shard: p.groupShard(cmds, idx)})
	}

	return groups
}

// plain sends the commands at idx in one DoMulti, with no transaction, and sets their replies in out. A nil idx is
// every command, in order: the commands go as they are, with no index and no copy. When compact is true, replies are
// stored sequentially in out[0:len(idx)].
func (p *Provider) plain(ctx context.Context, cmds []valkey.Completed, idx []int, out []reply, compact bool) {
	batch := cmds
	if idx != nil {
		batch = make([]valkey.Completed, len(idx))
		for n, i := range idx {
			batch[n] = cmds[i]
		}
	}

	results := p.client.DoMulti(ctx, batch...)
	if len(results) != len(batch) {
		p.fillAll(out, idx, ErrProtocol, compact)

		return
	}

	for n := range batch {
		out[outPos(idx, n, compact)] = replyOf(results[n])
	}
}

// position is the index in the commands of the n-th command of a group: idx[n], or n for a nil idx (every command).
func outPos(idx []int, n int, compact bool) int {
	if compact || idx == nil {
		return n
	}

	return idx[n]
}

// transaction sends the commands at idx as MULTI, the commands, EXEC, in one DoMulti, and sets their replies in out.
// It returns true only when MULTI or EXEC itself was refused by the store ACL (never for an inner command reply).
func (p *Provider) transaction(
	ctx context.Context, cmds []valkey.Completed, idx []int, out []reply, compact bool,
) bool {
	builder := p.client.B()

	size := len(cmds)
	if idx != nil {
		size = len(idx)
	}

	batch := make([]valkey.Completed, 0, size+txOverhead)
	batch = append(batch, builder.Multi().Build())

	if idx == nil {
		batch = append(batch, cmds...)
	} else {
		for _, i := range idx {
			batch = append(batch, cmds[i])
		}
	}

	batch = append(batch, builder.Exec().Build())
	results := p.client.DoMulti(ctx, batch...)

	if len(results) != len(batch) {
		p.fillAll(out, idx, ErrProtocol, compact)

		return false
	}

	for i := range results {
		if isMalformed(results[i].Error()) {
			p.fillAll(out, idx, results[i].Error(), compact)

			return false
		}
	}

	// a user without MULTI: the commands ran at once and EXEC says nothing of it, so the denial is read at its own reply
	if isDenied(results[0].Error()) {
		p.fillAll(out, idx, results[0].Error(), compact)

		return true
	}

	exec, err := results[len(results)-1].ToMessage()
	if err != nil {
		p.fillAll(out, idx, err, compact) // the transport, or EXECABORT: nothing of the transaction ran

		return isDenied(err)
	}

	items, err := exec.ToArray() // a RESP set is read as an array: valkey-go cannot tell them apart
	if err != nil || len(items) != size {
		p.fillAll(out, idx, ErrProtocol, compact)

		return false
	}

	for n := range items {
		out[outPos(idx, n, compact)] = reply{msg: items[n], err: items[n].Error()}
	}

	return false
}

// isDenied tells whether err is the reply of a store that refuses a command to this user: a permission error (NOPERM)
// or a command that the server does not know. No other error says anything of the permissions of the user.
func isDenied(err error) bool {
	reply, ok := valkeyerr.Reply(err)
	if !ok {
		return false
	}

	// valkey-go gives the text of an ERR reply without the ERR code
	msg := strings.TrimPrefix(reply.Error(), "ERR ")

	// EXEC refused by the ACL discards the transaction: the reply is an EXECABORT that names the NOPERM. An EXECABORT of
	// "previous errors" is a command that failed at queue time: it says nothing of EXEC.
	return strings.HasPrefix(msg, "NOPERM") || strings.HasPrefix(msg, "unknown command") ||
		strings.HasPrefix(
			msg,
			"unknown subcommand",
		) || strings.HasPrefix(msg, "EXECABORT Transaction discarded because of: NOPERM")
}

// disableTx turns the transaction off for the provider and logs one warning for the provider, the first time. The
// warning has no key, id or secret.
func (p *Provider) disableTx(ctx context.Context) {
	if !p.tx.CompareAndSwap(true, false) {
		return
	}

	p.txCheck.arm(p.now())

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
		"valkey segments: the user has no MULTI or EXEC permission (+multi +exec), so the segment lookups run "+
			"without a transaction: the existence of a set and the membership of an id are not read at one instant; "+
			"grant the permissions or set atomic to false; the relay tries again after one minute, then at twice the "+
			"wait up to 15 minutes, and goes back to the transaction when it is allowed")
}

// startRetryTx hands the try of the transaction to the background when it is off for a refusal and the time of the next
// try has come: the one caller that claims the try starts it and goes on with its own lookup at once, so that no
// evaluation waits for the try, pays its round trip or its timeout (one evaluation is one round trip). The try runs
// under the timeout of the provider, on a context that the caller cannot cancel (it ends with Shutdown), and is counted
// in [Status].TransactionTries, never in the round trips of an evaluation.
func (p *Provider) startRetryTx(ctx context.Context) {
	if p.txExplicit || p.tx.Load() || !p.txCheck.claim(p.now()) {
		return
	}

	if !p.admit() {
		p.txCheck.release()

		return
	}

	own := context.WithoutCancel(ctx) // the logger and the values of the caller, not its end

	panicguard.Go(own, "valkey segment transaction recheck", func() {
		defer p.inflight.Done()

		// the try is background work: a root span of its own, never a child of the request that claimed it; it ends
		// before the call is counted as done, so Shutdown sees it ended
		spanName, spanOpts := tracing.Background(tracing.ComponentSegments, "transaction recheck")

		spanCtx, span := p.tracing.Tracer().Start(own, spanName, spanOpts...)
		defer span.End()

		p.retryTx(spanCtx)
	})
}

// retryTx is the try of the transaction: one lookup command in MULTI/EXEC. It is back on when the command runs; any
// other reply (a refusal, a timeout of the provider, LOADING) leaves it off until the next try. A try that ended
// because Shutdown began is no failed try: the schedule is left as it was.
func (p *Provider) retryTx(ctx context.Context) {
	defer p.txTries.Add(1)

	// a panic of the client ends the try with no answer: the claim is given back, so that the next try can run
	settled := false

	defer func() {
		if !settled {
			p.txCheck.release()
		}
	}()

	// a call that reached the transaction had a segment, so there is a probe; the first lookup probe is the command, a
	// read of the first probe otherwise
	builder := p.client.B()
	probes := p.probeCommands(&builder)
	cmd := []valkey.Completed{
		probes[max(slices.IndexFunc(probes, func(each probe) bool { return !each.snapshot }), 0)].cmd,
	}

	callCtx, cancel, heldErr := p.heldContext(ctx, cmd...)
	if heldErr != nil {
		return // no answer of the store: the deferred release leaves the schedule as it was
	}

	defer cancel()

	out := make([]reply, 1)
	p.transaction(callCtx, cmd, []int{0}, out, false)

	// a key of another kind (WRONGTYPE) is an answer of the command: MULTI and EXEC ran, so the permission is back
	switch {
	case out[0].err != nil && p.stopCtx.Err() != nil:
		return // the provider is stopping: the schedule stays as it was
	case out[0].err != nil && !isWrongType(out[0].err):
		settled = true

		p.txCheck.failed(p.now())

		return
	}

	settled = true

	p.txCheck.done()
	p.tx.Store(true)

	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo,
		"valkey segments: the user may run MULTI and EXEC again, so the segment lookups run in a transaction again")
}

// fillAll sets err as the reply of each command at idx (every command for a nil idx or compact slice).
func (*Provider) fillAll(out []reply, idx []int, err error, compact bool) {
	if compact || idx == nil {
		for i := range out {
			out[i] = reply{err: err}
		}

		return
	}

	for _, i := range idx {
		out[i] = reply{err: err}
	}
}

// byShard groups plain command indexes by their cluster shard when the shard table is known, so a hung shard never
// blocks commands for healthy shards. Unknown tables or slots keep all indexes in one group.
func (p *Provider) byShard(cmds []valkey.Completed, idx []int) [][]int {
	if len(idx) == 0 {
		return nil
	}

	table := p.shards.Load()
	if table == nil || len(idx) <= 1 {
		return [][]int{idx}
	}

	const linearLimit = 8

	var (
		groups  [][]int
		shards  []string
		shardAt map[string]int
	)

	for _, cmdIdx := range idx {
		shard, ok := table.shardOf(cmds[cmdIdx].Slot())
		if !ok {
			return [][]int{idx}
		}

		pos := findShard(shards, shardAt, shard)
		if pos < 0 {
			pos = len(groups)
			groups = append(groups, nil)
			shards, shardAt = recordShard(shards, shardAt, shard, pos, linearLimit)
		}

		groups[pos] = append(groups[pos], cmdIdx)
	}

	return groups
}

func findShard(shards []string, shardAt map[string]int, shard string) int {
	if shardAt != nil {
		if found, ok := shardAt[shard]; ok {
			return found
		}

		return -1
	}

	for pos, seen := range shards {
		if seen == shard {
			return pos
		}
	}

	return -1
}

func recordShard(
	shards []string, shardAt map[string]int, shard string, pos, linearLimit int,
) ([]string, map[string]int) {
	switch {
	case shardAt != nil:
		shardAt[shard] = pos
	case len(shards) < linearLimit:
		return append(shards, shard), nil
	default:
		shardAt = make(map[string]int, len(shards)+1)
		for idx, seen := range shards {
			shardAt[seen] = idx
		}

		shardAt[shard] = pos
	}

	return shards, shardAt
}

// bySlot groups the indexes idx of the commands by the hash slot of their key, in the order of the first command of
// each slot. The commands of a slot keep their order.
func bySlot(cmds []valkey.Completed, idx []int) [][]int {
	const linearLimit = 8

	var (
		groups [][]int
		slots  []uint16
		slotAt map[uint16]int
	)

	for _, i := range idx {
		slot := cmds[i].Slot()
		pos := findSlot(slots, slotAt, slot)

		if pos < 0 {
			pos = len(groups)
			groups = append(groups, nil)
			slots, slotAt = recordSlot(slots, slotAt, slot, pos, linearLimit)
		}

		groups[pos] = append(groups[pos], i)
	}

	return groups
}

func findSlot(slots []uint16, slotAt map[uint16]int, slot uint16) int {
	if slotAt != nil {
		if found, ok := slotAt[slot]; ok {
			return found
		}

		return -1
	}

	for n, seen := range slots {
		if seen == slot {
			return n
		}
	}

	return -1
}

func recordSlot(
	slots []uint16, slotAt map[uint16]int, slot uint16, pos, linearLimit int,
) ([]uint16, map[uint16]int) {
	switch {
	case slotAt != nil:
		slotAt[slot] = pos
	case len(slots) < linearLimit:
		return append(slots, slot), nil
	default:
		slotAt = make(map[uint16]int, len(slots)+1)
		for n, seen := range slots {
			slotAt[seen] = n
		}

		slotAt[slot] = pos
	}

	return slots, slotAt
}

// idsInto appends the ids of the lookups at idx into dst, reusing its backing array.
func idsInto(dst []string, lookups []segment.Lookup, idx []int) []string {
	ids := slices.Grow(dst[:0], len(idx))
	for _, i := range idx {
		ids = append(ids, lookups[i].ID)
	}

	return ids
}
