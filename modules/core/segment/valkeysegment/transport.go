package valkeysegment

import (
	"context"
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

// txOverhead is the commands of a transaction that are not the commands of the lookups: MULTI and EXEC.
const txOverhead = 2

// group is the commands of one DoMulti, by index, and whether they run in a transaction.
type group struct {
	idx []int
	tx  bool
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
	out := make([]reply, len(cmds))

	// one group, on the caller's goroutine: no worker, no WaitGroup. DoMulti gets the caller's context as it did in a
	// worker, and a panic goes up to lookup, which answers every lookup Unknown
	if !useTx || !p.cluster {
		txDenied := false
		if useTx {
			txDenied = p.transaction(ctx, cmds, nil, out)
		} else {
			p.plain(ctx, cmds, nil, out)
		}

		return out, 1, txDenied
	}

	if allLone(lone) {
		p.plain(ctx, cmds, nil, out)

		return out, 1, false
	}

	if noneLoneSameSlot(cmds, lone) {
		txDenied := p.transaction(ctx, cmds, nil, out)

		return out, 1, txDenied
	}

	groups := p.groupsOf(cmds, lone)
	panics := make([]any, len(groups))
	denied := make([]atomic.Bool, len(groups))

	// at most MaxClusterConcurrency workers take the groups in turn: a call with many slots never opens one
	// DoMulti for each at once
	forEachBounded(MaxClusterConcurrency, len(groups), func(grp int) {
		defer func() { panics[grp] = recover() }()

		if groups[grp].tx {
			if p.transaction(ctx, cmds, groups[grp].idx, out) {
				denied[grp].Store(true)
			}
		} else {
			p.plain(ctx, cmds, groups[grp].idx, out)
		}
	})

	for _, caught := range panics {
		if caught != nil {
			panic(caught) // lookup answers every lookup Unknown
		}
	}

	txDenied := false

	for i := range denied {
		if denied[i].Load() {
			txDenied = true

			break
		}
	}

	return out, len(groups), txDenied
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
func (*Provider) groupsOf(cmds []valkey.Completed, lone []bool) []group {
	var plain, inTx []int

	for i := range cmds {
		if lone[i] {
			plain = append(plain, i)
		} else {
			inTx = append(inTx, i)
		}
	}

	var groups []group

	for _, idx := range bySlot(cmds, inTx) {
		groups = append(groups, group{idx: idx, tx: true})
	}

	if len(plain) > 0 {
		groups = append(groups, group{idx: plain})
	}

	return groups
}

// plain sends the commands at idx in one DoMulti, with no transaction, and sets their replies in out. A nil idx is
// every command, in order: the commands go as they are, with no index and no copy.
func (p *Provider) plain(ctx context.Context, cmds []valkey.Completed, idx []int, out []reply) {
	batch := cmds
	if idx != nil {
		batch = make([]valkey.Completed, len(idx))
		for n, i := range idx {
			batch[n] = cmds[i]
		}
	}

	results := p.client.DoMulti(ctx, batch...)
	if len(results) != len(batch) {
		p.fillAll(out, idx, ErrProtocol)

		return
	}

	for n := range batch {
		out[position(idx, n)] = replyOf(results[n])
	}
}

// position is the index in the commands of the n-th command of a group: idx[n], or n for a nil idx (every command).
func position(idx []int, n int) int {
	if idx == nil {
		return n
	}

	return idx[n]
}

// transaction sends the commands at idx as MULTI, the commands, EXEC, in one DoMulti, and sets their replies in out.
// It returns true only when MULTI or EXEC itself was refused by the store ACL (never for an inner command reply).
func (p *Provider) transaction(ctx context.Context, cmds []valkey.Completed, idx []int, out []reply) bool {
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
		p.fillAll(out, idx, ErrProtocol)

		return false
	}

	for i := range results {
		if isMalformed(results[i].Error()) {
			p.fillAll(out, idx, results[i].Error())

			return false
		}
	}

	// a user without MULTI: the commands ran at once and EXEC says nothing of it, so the denial is read at its own reply
	if isDenied(results[0].Error()) {
		p.fillAll(out, idx, results[0].Error())

		return true
	}

	exec, err := results[len(results)-1].ToMessage()
	if err != nil {
		p.fillAll(out, idx, err) // the transport, or EXECABORT: nothing of the transaction ran

		return isDenied(err)
	}

	items, err := exec.ToArray() // a RESP set is read as an array: valkey-go cannot tell them apart
	if err != nil || len(items) != size {
		p.fillAll(out, idx, ErrProtocol)

		return false
	}

	for n := range items {
		out[position(idx, n)] = reply{msg: items[n], err: items[n].Error()}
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
	p.transaction(callCtx, cmd, []int{0}, out)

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

// fillAll sets err as the reply of each command at idx (every command for a nil idx).
func (*Provider) fillAll(out []reply, idx []int, err error) {
	if idx == nil {
		for i := range out {
			out[i] = reply{err: err}
		}

		return
	}

	for _, i := range idx {
		out[i] = reply{err: err}
	}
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

// forEachBounded calls visit for each index below count, from at most limit goroutines, and waits for them.
func forEachBounded(limit, count int, visit func(int)) {
	if count == 1 {
		// one item: on the caller's goroutine, with no worker and no WaitGroup; visit guards against a panic itself
		visit(0)

		return
	}

	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)

	for range min(limit, count) {
		wg.Go(func() {
			for {
				idx := int(next.Add(1) - 1)
				if idx >= count {
					return
				}

				visit(idx)
			}
		})
	}

	wg.Wait()
}

// idsInto appends the ids of the lookups at idx into dst, reusing its backing array.
func idsInto(dst []string, lookups []segment.Lookup, idx []int) []string {
	ids := slices.Grow(dst[:0], len(idx))
	for _, i := range idx {
		ids = append(ids, lookups[i].ID)
	}

	return ids
}
