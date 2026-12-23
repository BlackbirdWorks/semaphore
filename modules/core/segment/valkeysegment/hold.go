package valkeysegment

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// rangeParts is the least parts of a range of CLUSTER SLOTS: from, to and the primary.
	rangeParts = 3
	// nodeParts is the least parts of a node of CLUSTER SLOTS: host and port.
	nodeParts = 2
	// slotCount is the number of hash slots of a cluster.
	slotCount = 16384
	// wordBits is the number of slots in one word of a slotSet.
	wordBits = 64
	// shardRefreshGap rate-limits background CLUSTER SLOTS refreshes on store failures or reply errors.
	shardRefreshGap = 5 * time.Second
	// missingShardRefreshGap retries sooner when no shard table is loaded and the last fetch failed on transport.
	missingShardRefreshGap = reviveGap
)

const (
	// heldNot: the call goes on.
	heldNot holdEnd = iota
	// heldTimeout: the wait used the whole timeout.
	heldTimeout
	// heldStopped: Shutdown began during the wait.
	heldStopped
)

const (
	shardsLoaded loadShardsOutcome = iota
	shardsFailedTransport
	shardsFailedReply
)

// errHeld is the error of a call that waited for a reconnect for its whole timeout: the store did not answer in time.
var errHeld = fmt.Errorf("valkey segment: waiting for the connection to open again: %w", context.DeadlineExceeded)

// downShards is a set of shards.
type downShards = map[string]struct{}

// shardTable maps a hash slot to the shard that serves it, from the reply of CLUSTER SLOTS. It tells which calls need
// the shard whose connection is being opened again: valkey-go chooses the node of a command inside the client and
// shows no part of that choice.
type shardTable struct {
	ranges []shardRange
}

type shardRange struct {
	shard    string
	from, to int64
}

// slotSet is a set of the hash slots of a cluster, one bit each.
type slotSet [slotCount / wordBits]uint64

// holdEnd tells how the wait of [Provider.holdBack] ended.
type holdEnd int

// loadShardsOutcome classifies one CLUSTER SLOTS attempt so background refreshes back off appropriately.
type loadShardsOutcome uint8

// heldSplit divides a lookup call during a cluster reconnect into lookups on healthy shards (readyIdx) and lookups
// on shards that are opening again (heldIdx, with their commands in heldCmds).
type heldSplit struct {
	readyIdx    []int
	heldIdx     []int
	heldCmds    []valkey.Completed
	readyShards []string
	heldShards  []string
}

// shardOf returns the shard of a slot, false when the table does not know the slot.
func (t *shardTable) shardOf(slot uint16) (string, bool) {
	for _, each := range t.ranges {
		if int64(slot) >= each.from && int64(slot) <= each.to {
			return each.shard, true
		}
	}

	return "", false
}

// claim adds the slots from to last to the set; false when a slot is out of the cluster, the range is backwards or a
// slot of it is in the set already.
func (s *slotSet) claim(from, last int64) bool {
	if from < 0 || last >= slotCount || from > last {
		return false
	}

	for slot := from; slot <= last; slot++ {
		word, bit := slot/wordBits, uint64(1)<<(slot%wordBits)
		if s[word]&bit != 0 {
			return false
		}

		s[word] |= bit
	}

	return true
}

// parseShards reads the reply of CLUSTER SLOTS: for each range of slots its first node (the primary) names the shard.
// A reply is taken whole or not at all: a range outside the slots, a backwards range or two ranges that share a slot
// make it no table (the table is at most one range for each slot: 32 bytes and the node name each, 16384 at most).
func parseShards(msg valkey.ValkeyMessage) (*shardTable, error) {
	entries, err := msg.ToArray()
	if err != nil {
		return nil, fmt.Errorf("cluster slots: %w", err)
	}

	table := &shardTable{ranges: make([]shardRange, 0, min(len(entries), slotCount))}

	var claimed slotSet

	for _, entry := range entries {
		parts, partsErr := entry.ToArray()
		if partsErr != nil || len(parts) < rangeParts {
			return nil, fmt.Errorf("cluster slots: %w: a range with %d parts", ErrProtocol, len(parts))
		}

		from, fromErr := parts[0].AsInt64()
		last, lastErr := parts[1].AsInt64()
		node, nodeErr := parts[2].ToArray()

		if fromErr != nil || lastErr != nil || nodeErr != nil || len(node) < nodeParts {
			return nil, fmt.Errorf("cluster slots: %w: a range that is not read", ErrProtocol)
		}

		if !claimed.claim(from, last) {
			return nil, fmt.Errorf("cluster slots: %w: slots %d to %d are out of the cluster or listed twice",
				ErrProtocol, from, last)
		}

		//nolint:errcheck // sentinel address parsing ignores malformed entry
		host, _ := node[0].ToString()
		//nolint:errcheck // sentinel address parsing ignores malformed entry
		port, _ := node[1].AsInt64()

		table.ranges = append(table.ranges, shardRange{
			from: from, to: last, shard: net.JoinHostPort(host, strconv.FormatInt(port, 10)),
		})
	}

	return table, nil
}

// loadShards reads the slots of the cluster, for the calls that wait for a reconnect: a failure keeps the table that
// was known (a call then waits for any reconnect, as it did before the table).
func (p *Provider) loadShards(ctx context.Context) {
	p.loadShardsWith(ctx, false, true)
}

func (p *Provider) loadShardsWith(ctx context.Context, useCallerCtx, recordTransport bool) loadShardsOutcome {
	if !p.cluster {
		return shardsLoaded
	}

	outcome := shardsFailedReply

	defer func() {
		//nolint:errcheck // discards recovered panic value in defer; a client that panics leaves the table as it was
		_ = recover()

		if recordTransport || outcome != shardsFailedTransport {
			p.markShardsAttempt(outcome)
		}
	}()

	callCtx := ctx

	if !useCallerCtx {
		var cancel context.CancelFunc

		callCtx, cancel = p.callContext(ctx)
		defer cancel()
	}

	builder := p.client.B()

	// one command, one result (a client that returns none leaves the table as it was)
	results := p.client.DoMulti(callCtx, builder.ClusterSlots().Build())

	for _, res := range results[:min(len(results), 1)] {
		msg, err := res.ToMessage()
		if err != nil {
			if isTransportErr(err) {
				outcome = shardsFailedTransport
			}

			return outcome
		}

		table, err := parseShards(msg)
		if err == nil {
			p.shards.Store(table)

			outcome = shardsLoaded
		}
	}

	return outcome
}

// loadShardsFromNodes queries CLUSTER SLOTS across all known cluster nodes concurrently and stores the first valid
// shard table so a hung node picked by random InitSlot selection cannot keep the shard table missing or stale.
func (p *Provider) loadShardsFromNodes(ctx context.Context) loadShardsOutcome {
	nodes := p.client.Nodes()
	if len(nodes) == 0 {
		return shardsFailedTransport
	}

	nodeCtx, cancel := p.callContext(ctx)
	defer cancel()

	go func() {
		select {
		case <-p.revive.stop:
			cancel()
		case <-nodeCtx.Done():
		}
	}()

	results := make(chan loadShardsOutcome, len(nodes))

	for _, node := range nodes {
		p.inflight.Go(func() {
			results <- p.queryNodeSlots(nodeCtx, node, cancel)
		})
	}

	outcome := shardsFailedTransport

	for range len(nodes) {
		got := <-results
		if got == shardsLoaded {
			return shardsLoaded
		}

		if got == shardsFailedReply {
			outcome = shardsFailedReply
		}
	}

	return outcome
}

func (p *Provider) queryNodeSlots(
	ctx context.Context,
	node valkey.Client,
	cancel context.CancelFunc,
) loadShardsOutcome {
	outcome := shardsFailedReply

	func() {
		defer func() {
			//nolint:errcheck // discards recovered panic value in defer; a failing node must not crash refresh
			_ = recover()
		}()

		builder := node.B()

		replies := node.DoMulti(ctx, builder.ClusterSlots().Build())
		if len(replies) == 0 {
			return
		}

		msg, err := replies[0].ToMessage()
		if err != nil {
			if isTransportErr(err) {
				outcome = shardsFailedTransport
			}

			return
		}

		table, err := parseShards(msg)
		if err != nil {
			return
		}

		p.shards.Store(table)
		cancel()

		outcome = shardsLoaded
	}()

	return outcome
}

func (p *Provider) markShardsAttempt(outcome loadShardsOutcome) {
	p.shardsAt.Store(int64(p.now().Sub(p.revive.epoch)) + 1)
	p.shardsTransportErr.Store(outcome == shardsFailedTransport)
}

func (p *Provider) shardsRefreshDue() bool {
	last := p.shardsAt.Load()
	if last == 0 {
		return p.shards.Load() == nil
	}

	gap := shardRefreshGap
	if p.shards.Load() == nil && p.shardsTransportErr.Load() {
		gap = missingShardRefreshGap
	}

	return int64(p.now().Sub(p.revive.epoch)) >= last+int64(gap)
}

// maybeRefreshShards starts a rate-limited background CLUSTER SLOTS refresh once Init has been called, so a cluster
// that started with a hung node or moved a slot recovers shard isolation without delaying lookups.
func (p *Provider) maybeRefreshShards(ctx context.Context) {
	if !p.cluster || !p.initTried.Load() || p.closed.Load() {
		return
	}

	if !p.shardsRefreshDue() || !p.shardsRefreshing.CompareAndSwap(false, true) {
		return
	}

	if !p.admit() {
		p.shardsRefreshing.Store(false)

		return
	}

	own := logctx.With(context.WithoutCancel(ctx), p.logger)

	panicguard.Go(own, "valkey segment shard refresh", func() {
		defer p.inflight.Done()
		defer p.shardsRefreshing.Store(false)

		spanName, spanOpts := tracing.Background(tracing.ComponentSegments, "shard refresh")

		spanCtx, span := p.tracing.Tracer().Start(own, spanName, spanOpts...)
		defer span.End()

		refreshCtx, cancel := p.callContext(spanCtx)
		defer cancel()

		go func() {
			select {
			case <-p.revive.stop:
				cancel()
			case <-refreshCtx.Done():
			}
		}()

		var outcome loadShardsOutcome
		if len(p.client.Nodes()) > 0 {
			outcome = p.loadShardsFromNodes(spanCtx)
		} else {
			outcome = p.loadShardsWith(refreshCtx, true, false)
		}

		p.markShardsAttempt(outcome)
	})
}

// shardsOf returns the shards that the commands need; false when a command has no slot or the table does not know it:
// the commands then need every shard.
func (p *Provider) shardsOf(cmds []valkey.Completed) (downShards, bool) {
	table := p.shards.Load()
	if table == nil {
		return nil, false
	}

	out := downShards{}

	for i := range cmds {
		shard, ok := table.shardOf(cmds[i].Slot()) // a command with no slot is past the last range
		if !ok {
			return nil, false
		}

		out[shard] = struct{}{}
	}

	return out, true
}

// needs reports whether the commands need a shard whose connection is being opened again.
func (p *Provider) needs(run *revival, cmds []valkey.Completed) bool {
	down := run.down.Load()
	table := p.shards.Load()

	if down == nil || table == nil {
		return true
	}

	for i := range cmds {
		shard, ok := table.shardOf(cmds[i].Slot()) // a command with no slot is past the last range
		if !ok {
			return true
		}

		if _, bad := (*down)[shard]; bad {
			return true
		}
	}

	return false
}

// holdBack holds a call back while a reconnect runs for a connection that the call needs, for at most the timeout of
// the provider, and returns what is left of the timeout for the call. A call that went on would open the connection
// itself, under its own short timeout, and win the race for it against the reconnect (valkey-go lets one dial at a
// time, and every other command waits for it, whatever its own context): the dial that the call starts ends at its
// timeout and the connection never opens. A call that the wait cannot let go on in time ends as a timeout, as it would
// behind the dial, and starts no dial of its own. On a cluster only the calls of the shard that is opening again wait:
// the others go straight to their nodes. The second result says how the wait ended when it did not let the call go on:
// as a timeout, or because Shutdown began (the reconnect ends with it and the shard stays down: the call must not go on
// to wait out its timeout in front of a Shutdown that waits for it).
func (p *Provider) holdBack(ctx context.Context, cmds []valkey.Completed) (time.Duration, holdEnd) {
	return p.holdBackFor(ctx, cmds, p.timeout)
}

func (p *Provider) holdBackFor(
	ctx context.Context,
	cmds []valkey.Completed,
	bound time.Duration,
) (time.Duration, holdEnd) {
	run := p.revive.run.Load()
	if run == nil || len(cmds) == 0 || !p.needs(run, cmds) {
		return bound, heldNot
	}

	started := clock.Start()
	waitCtx, cancel := context.WithTimeout(ctx, bound)

	defer cancel()

	select {
	case <-p.revive.stop:
		return bound, heldStopped
	case <-run.done:
		select {
		case <-p.revive.stop: // the reconnect ended because Shutdown began: both are ready, the stop is the cause
			return bound, heldStopped
		default:
		}

		return max(bound-clock.Since(started), time.Nanosecond), heldNot
	case <-waitCtx.Done():
	}

	// the caller left: the call says so. The end of the budget of the relay is no caller: it is a timeout.
	ctxErr := ctx.Err()
	if ctxErr != nil && (!segment.IsBudget(ctx) || !segmentcall.CallerDeadline(ctxErr)) {
		return bound, heldNot
	}

	return 0, heldTimeout
}

// splitHeld splits a lookup call during a cluster reconnect when some commands target healthy shards and others target
// shards in run.down. It returns false when every command goes one way or when the shard table is unknown.
func (p *Provider) splitHeld(
	run *revival,
	lookups []segment.Lookup,
	steps []step,
	cmds []valkey.Completed,
) (heldSplit, bool) {
	down := run.down.Load()
	table := p.shards.Load()

	if down == nil || table == nil {
		return heldSplit{}, false
	}

	held := make([]bool, len(lookups))

	var (
		heldCmds    []valkey.Completed
		readyShards []string
		heldShards  []string
		heldSteps   int
		readySteps  int
	)

	for stepIdx := range steps {
		shard, ok := table.shardOf(cmds[stepIdx].Slot())
		if !ok {
			return heldSplit{}, false
		}

		if _, bad := (*down)[shard]; bad {
			heldSteps++

			heldCmds = append(heldCmds, cmds[stepIdx])
			heldShards = appendUnique(heldShards, shard)

			for pos := range steps[stepIdx].count() {
				held[steps[stepIdx].lookupIndex(pos)] = true
			}
		} else {
			readySteps++
			readyShards = appendUnique(readyShards, shard)
		}
	}

	if heldSteps == 0 || readySteps == 0 {
		return heldSplit{}, false
	}

	var readyIdx, heldIdx []int

	for i := range held {
		if held[i] {
			heldIdx = append(heldIdx, i)
		} else {
			readyIdx = append(readyIdx, i)
		}
	}

	return heldSplit{
		readyIdx: readyIdx, heldIdx: heldIdx, heldCmds: heldCmds,
		readyShards: readyShards, heldShards: heldShards,
	}, true
}

func appendUnique(dst []string, val string) []string {
	if slices.Contains(dst, val) {
		return dst
	}

	return append(dst, val)
}

// heldContext is the context of a store call that sends cmds: [Provider.callContext] after the wait of holdBack, so
// that every call of the provider (lookups, snapshot reads, metadata, probes) stays off the connection that a reconnect
// is opening. The error is errHeld when the wait used the whole timeout: the call must not be sent then.
func (p *Provider) heldContext(
	ctx context.Context, cmds ...valkey.Completed,
) (context.Context, context.CancelFunc, error) {
	bound, end := p.holdBack(ctx, cmds)
	if end == heldTimeout {
		return nil, nil, errHeld
	}

	callCtx, stop, cancel := p.callContextFor(ctx, bound)
	if end == heldStopped {
		cancel() // the call ends as canceled, as one that Shutdown cancels: it is not sent
	}

	return callCtx, func() {
		stop()
		cancel()
	}, nil
}

// scopeReconnect sets the shards that a reconnect opens again to the shards of the call that started it. Until it is
// set (and when the shards are not known) every call waits.
func (p *Provider) scopeReconnect(run *revival, lookups []segment.Lookup) {
	if !p.cluster {
		return
	}

	steps := p.plan(lookups, &Observation{})
	if down, known := p.shardsOf(p.commands(lookups, steps)); known {
		run.down.Store(&down)
	}
}

// narrowReconnect keeps only the shards of the commands that failed to connect: the shards that answered are open.
func (p *Provider) narrowReconnect(run *revival, cmds []valkey.Completed, replies []reply) {
	if run.down.Load() == nil {
		return
	}

	var failed []valkey.Completed

	for i := range replies {
		if connectionFailed(replies[i : i+1]) {
			failed = append(failed, cmds[i])
		}
	}

	if down, known := p.shardsOf(failed); known {
		run.down.Store(&down)
	}
}

// narrowGroup removes the shards of an answered cluster group from run.down so healthy shards stop waiting as soon as
// their group completes during a reconnect.
func (p *Provider) narrowGroup(run *revival, cmds []valkey.Completed, idx []int, replies []reply) {
	if len(replies) == 0 || connectionFailed(replies) {
		return
	}

	down := run.down.Load()
	table := p.shards.Load()

	if down == nil || table == nil {
		return
	}

	count := len(cmds)
	if idx != nil {
		count = len(idx)
	}

	var next downShards

	for pos := range count {
		cmdIdx := pos
		if idx != nil {
			cmdIdx = idx[pos]
		}

		shard, ok := table.shardOf(cmds[cmdIdx].Slot())
		if !ok {
			continue
		}

		if _, bad := (*down)[shard]; !bad {
			continue
		}

		if next == nil {
			next = make(downShards, len(*down)-1)
			for key := range *down {
				next[key] = struct{}{}
			}
		}

		delete(next, shard)
	}

	if next != nil {
		run.down.Store(&next)
	}
}
