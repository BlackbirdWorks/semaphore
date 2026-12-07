package valkeyexporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
)

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "valkeyexporter: ".
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("valkeyexporter: closed")
	// ErrUnavailable is the class of a failure that is not a reply of the server and not the end of the context: a
	// connection that was refused, broke or timed out. The error of the client holds the address of the server, so
	// only the class reaches a log.
	ErrUnavailable = errors.New("valkeyexporter: store unavailable")
	// ErrBatch is wrapped around the first failed command of a batch.
	ErrBatch = errors.New("valkeyexporter: write failed")
	// ErrTransactionsRefused is the class of a flush that the server stopped before any count was sent: the user may not
	// run MULTI (a missing permission class, "transaction" commands). Nothing was sent, dropped or remembered.
	ErrTransactionsRefused = errors.New("valkeyexporter: transactions refused (the user needs MULTI, EXEC and DISCARD)")
	// ErrHeldBack is wrapped around the failure of a flush that kept flag sets back, because remembering the records
	// of more sets than [MaxRemembered] would let a resend count them twice.
	ErrHeldBack = errors.New("valkeyexporter: flag sets held back")
)

// DefaultKeyPrefix is the key prefix of an entry that sets none.
const DefaultKeyPrefix = layout.DefaultPrefix

// Exporter writes usage records to Valkey. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	// Dial makes the client. It runs at the first export (and again after a failed dial), never when the exporter is
	// built, so a store that is down at start does not stop the relay.
	Dial func() (valkey.Client, error)
	// Now is the clock of the pruning and of the expiry of the "last" set; nil takes [clock.Now].
	Now    func() time.Time
	client valkey.Client
	// written holds the records of the flag sets that a failed flush left behind written: the event store sends the
	// same records again, and a set that was written is not counted twice. Guarded by mu; see [Exporter.MaxRemembered].
	written map[*exporter.UsageEvent]struct{}
	// slow holds the flag sets whose last call used up the deadline of a flush: they go last in the next flush, so
	// that a node that does not answer cannot keep the sets of healthy nodes from being sent. Guarded by mu.
	slow map[string]struct{}
	// KeyPrefix starts every key; it holds no brace. Empty takes [DefaultKeyPrefix].
	KeyPrefix string
	// droppedCode is the code of the refusal of the last flush, empty for none.
	droppedCode string
	// HourlyRetention is how long after its end an hourly bucket lives; zero turns hourly buckets off.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero turns daily buckets off.
	DailyRetention time.Duration
	// LastUsedRetention is how long after its last use a flag stays in the "last use" set; zero never prunes it. It
	// is independent of the bucket retentions: "unused for 90 days" needs more than the buckets keep.
	LastUsedRetention time.Duration
	// Timeout bounds the calls of one flush, all of them together. Zero means [storekit.DefaultCloudRequestTimeout].
	Timeout time.Duration
	// MaxRemembered caps the records that the exporter remembers as written; zero takes [DefaultMaxRemembered]. A flag
	// set whose records would not fit is held back for a later flush.
	MaxRemembered int

	// dropped is the number of counts (the sum of the increments) lost to a refusal for good.
	dropped atomic.Int64
	// held is the number of flag sets held back by the cap, summed over all flushes.
	held atomic.Int64
	// remembered mirrors len(written) for [Exporter.Remembered].
	remembered atomic.Int64
	mu         sync.Mutex
	closed     bool
	// capped is true while the cap holds sets back.
	capped bool
	// noTx is true while the server refuses MULTI.
	noTx bool
}

// DefaultMaxRemembered caps the memory of the written records of a failed flush. A flag set that would not fit is held
// back (not written) until the memory clears, so a resend never counts a record twice.
const DefaultMaxRemembered = 1 << 16

// rounds is the number of times a flag set whose write may pass is sent in one flush: the first time and one repeat.
const rounds = 2

// Dropped is the sum of the counts that this exporter lost for good since it was built: the increments that the
// server refused with an error that a repeat cannot cure (WRONGTYPE, NOPERM, a command that is not allowed). They are
// never sent again, so that one bad key cannot make every later flush fail.
func (e *Exporter) Dropped() int64 { return e.dropped.Load() }

// Remembered is the number of records that the exporter now remembers as written by a flush that failed.
func (e *Exporter) Remembered() int { return int(e.remembered.Load()) }

// Held is the number of flag sets that the cap held back, summed over all flushes.
func (e *Exporter) Held() int64 { return e.held.Load() }

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// Close closes the client, if one was made. Exports after it fail with [ErrClosed].
func (e *Exporter) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.closed = true

	if e.client != nil {
		e.client.Close()
		e.client = nil
	}

	return nil
}

// Export writes the records in one pipelined batch.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		// nothing is queued, so nothing is pending a resend
		e.forget(ctx)

		return nil
	}

	keys, err := e.layout()
	if err != nil {
		return err
	}

	events = e.unwritten(events)
	if len(events) == 0 {
		// a resend of which every record was written by the flush that failed
		e.forget(ctx)

		return nil
	}

	now := e.clockNow()

	batch, err := usagefold.Fold(events, usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
		LastUsedRetention: e.LastUsedRetention, Now: func() time.Time { return now },
	})
	if err != nil {
		return fmt.Errorf("valkeyexporter: %w", err)
	}

	if len(batch.Sets) == 0 {
		// the batch has nothing to write: the manager consumes it
		e.forget(ctx)

		return nil
	}

	batch, held := e.admit(ctx, events, batch)

	done, err := e.flush(ctx, keys, batch, now)
	if err != nil {
		e.remember(events, done)

		return err
	}

	if held > 0 {
		e.remember(events, done)

		return fmt.Errorf(
			"%w: %w: %d flag sets wait for the memory of written records to clear",
			ErrBatch,
			ErrHeldBack,
			held,
		)
	}

	e.forget(ctx)

	return nil
}

// admit leaves out of the batch the flag sets whose records the exporter could not remember if this flush failed: a
// record is written only if it can be remembered. Sets are taken in name order while they fit under the cap. When
// none fits, the first one goes anyway, so that the exporter always progresses (the memory then exceeds the cap by the
// records of that set, which the event store holds anyway). It returns the batch to write and the number of sets held.
func (e *Exporter) admit(
	ctx context.Context,
	events []exporter.ExportableEvent,
	batch usagefold.Batch,
) (usagefold.Batch, int) {
	sizes := map[string]int{}

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			sizes[rec.FlagSet]++
		}
	}

	e.mu.Lock()
	room := e.maxRemembered() - len(e.written)
	e.mu.Unlock()

	var (
		keep = make(map[string]*usagefold.Set, len(batch.Sets))
		held []string
	)

	for _, name := range batch.SetNames() {
		if sizes[name] <= room {
			room -= sizes[name]
			keep[name] = batch.Sets[name]

			continue
		}

		held = append(held, name)
	}

	if len(keep) == 0 {
		keep[held[0]] = batch.Sets[held[0]]
		held = held[1:]
	}

	e.held.Add(int64(len(held)))
	e.noteCap(ctx, len(held) > 0)

	batch.Sets = keep

	return batch, len(held)
}

// noteCap logs when the cap starts to hold sets back (WARN) and when it stops (INFO, from forget).
func (e *Exporter) noteCap(ctx context.Context, capped bool) {
	e.mu.Lock()
	changed := capped && !e.capped
	e.capped = e.capped || capped
	e.mu.Unlock()

	if changed {
		logctx.Component(logctx.From(ctx), "exporter").LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter holds flag sets back: the memory of written records is full",
			slog.Int("limit", e.maxRemembered()))
	}
}

func (e *Exporter) maxRemembered() int {
	if e.MaxRemembered <= 0 {
		return DefaultMaxRemembered
	}

	return e.MaxRemembered
}

// unwritten leaves out the records that an earlier failed flush wrote. The event store hands the same record values
// (pointers) of a batch back when a flush fails; a new batch holds new values, even when its counts are equal.
func (e *Exporter) unwritten(events []exporter.ExportableEvent) []exporter.ExportableEvent {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.written) == 0 {
		return events
	}

	out := make([]exporter.ExportableEvent, 0, len(events))

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			if _, done := e.written[rec]; done {
				continue
			}
		}

		out = append(out, event)
	}

	return out
}

// remember keeps the records of the flag sets in done, which a failed flush left behind written.
func (e *Exporter) remember(events []exporter.ExportableEvent, done map[string]struct{}) {
	if len(done) == 0 {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.written == nil {
		e.written = map[*exporter.UsageEvent]struct{}{}
	}

	for _, event := range events {
		rec, ok := event.(*exporter.UsageEvent)
		if !ok {
			continue
		}

		if _, wrote := done[rec.FlagSet]; wrote {
			e.written[rec] = struct{}{}
		}
	}

	e.remembered.Store(int64(len(e.written)))
}

// forget clears the memory of written records, after an export that the manager consumes (it returned nil).
func (e *Exporter) forget(ctx context.Context) {
	e.mu.Lock()
	e.written = nil
	e.slow = nil
	was := e.capped
	e.capped = false
	e.mu.Unlock()

	e.remembered.Store(0)

	if was {
		logctx.Component(logctx.From(ctx), "exporter").LogAttrs(ctx, slog.LevelInfo,
			"the usage exporter holds no flag sets back again")
	}
}

// flush writes each flag set as one transaction (MULTI, the commands, EXEC) each as one pipeline. A set that the server
// did not commit and that may pass (a connection that broke, a server that is loading, a login that failed) is sent
// again once, alone: a committed set never is. A set that the server refuses for good is dropped and counted. It
// returns the sets that left nothing to send again (written or dropped), and an error when the flush must be repeated.
func (e *Exporter) flush(
	ctx context.Context, keys layout.Layout, batch usagefold.Batch, now time.Time,
) (map[string]struct{}, error) {
	e.mu.Lock()
	err := e.open()
	client := e.client
	e.mu.Unlock()

	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	err = e.probe(ctx, client)
	if err != nil {
		return nil, err
	}

	var (
		state   flushState
		first   error
		pending = e.sendOrder(batch.SetNames())
	)

	for round := 0; round < rounds && len(pending) > 0; round++ {
		var failed error

		pending, failed = e.round(ctx, client, keys, batch, pending, now, &state)
		first = cmpErr(first, failed)
	}

	e.noteDropped(ctx, state.lost)

	done := make(map[string]struct{}, len(batch.Sets))
	for name := range batch.Sets {
		done[name] = struct{}{}
	}

	for _, name := range pending {
		delete(done, name)
	}

	e.settleSlow(done)

	switch {
	case len(pending) > 0:
		return done, fmt.Errorf(
			"%w: %d of %d flag sets not written: %w", ErrBatch, len(pending), len(batch.Sets), first)
	case state.outage != nil:
		return done, fmt.Errorf("%w: the server refused MULTI: %w", ErrBatch, state.outage)
	}

	return done, nil
}

// sendOrder puts the flag sets whose last call used up the deadline of a flush after all others, so that a node that
// does not answer holds back the sets of healthy nodes only in the flush that first meets it.
func (e *Exporter) sendOrder(names []string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.slow) == 0 {
		return names
	}

	order := make([]string, 0, len(names))

	for _, name := range names {
		if _, late := e.slow[name]; !late {
			order = append(order, name)
		}
	}

	for _, name := range names {
		if _, late := e.slow[name]; late {
			order = append(order, name)
		}
	}

	return order
}

func (e *Exporter) markSlow(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.slow == nil {
		e.slow = map[string]struct{}{}
	}

	e.slow[name] = struct{}{}
}

// settleSlow forgets the slow flag sets that this flush delivered.
func (e *Exporter) settleSlow(done map[string]struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for name := range done {
		delete(e.slow, name)
	}
}

// probe proves that the connection accepts transactions before any count is sent: MULTI and DISCARD in one round trip.
// Both are keyless, so the valkey-go cluster client sends them to one node of its choice (the primary of the first slot
// it knows), not to the node of the first flag set; ACLs are per user and normally the same on every node, and a node
// that refuses MULTI later is judged by [judgeMultiRefused] when its set is sent. A refused MULTI fails the flush with
// nothing sent, dropped or remembered.
func (e *Exporter) probe(ctx context.Context, client valkey.Client) error {
	replies := client.DoMulti(ctx, client.B().Multi().Build(), client.B().Discard().Build())

	err := replies[0].Error()
	e.noteTransactions(ctx, err)

	if err == nil {
		return nil
	}

	cause := replyOnly(err)

	if code, replied := replyCodeOf(err); replied && code == codeNoPerm {
		return fmt.Errorf("%w: %w: %w", ErrBatch, ErrTransactionsRefused, cause)
	}

	return fmt.Errorf("%w: %w", ErrBatch, cause)
}

// noteTransactions logs when the server starts to refuse MULTI (WARN) and when it accepts it again (INFO).
func (e *Exporter) noteTransactions(ctx context.Context, err error) {
	refused := err != nil

	e.mu.Lock()
	changed := refused != e.noTx
	e.noTx = refused
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if refused {
		code, _ := replyCodeOf(err)
		logger.LogAttrs(ctx, slog.LevelWarn, "the usage exporter cannot start a transaction: nothing is sent",
			slog.String("code", code))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter can start a transaction again")
}

// flushState is what the rounds of one flush collect.
type flushState struct {
	// outage is the first failure of a set whose commands ran without a transaction (the server refused MULTI only):
	// the set is written and not sent again, and the flush fails so that the operator sees the refusal.
	outage error
	lost   lossTally
}

// cmpErr keeps the first error that is set.
func cmpErr(first, next error) error {
	if first != nil {
		return first
	}

	return next
}

func (e *Exporter) timeout() time.Duration {
	if e.Timeout <= 0 {
		return storekit.DefaultCloudRequestTimeout
	}

	return e.Timeout
}

// round sends the pending flag sets and returns the ones that may still be sent, with the first error.
func (e *Exporter) round(
	ctx context.Context, client valkey.Client, keys layout.Layout, batch usagefold.Batch, pending []string,
	now time.Time, state *flushState,
) ([]string, error) {
	var (
		retry []string
		first error
	)

	// one pipeline for each flag set: on a cluster the commands of one call must share a slot, and a transaction's keys
	// do (the hash tag of the flag set)
	for _, name := range pending {
		held := e.transaction(client, keys, name, batch.Sets[name], now)
		live := ctx.Err() == nil
		verdict := judge(client.DoMulti(ctx, held.cmds...), held.weights)

		if live && verdict.retry && ctx.Err() != nil {
			// this call used up the deadline: the sets after it never got their turn
			e.markSlow(name)
		}

		state.lost.add(verdict)

		if verdict.applied {
			state.outage = cmpErr(state.outage, verdict.err)
		}

		if verdict.retry {
			retry = append(retry, name)
			first = cmpErr(first, verdict.err)
		}
	}

	return retry, first
}

// group is the transaction of one flag set.
type group struct {
	name string
	cmds []valkey.Completed
	// weights holds, for each command between MULTI and EXEC, the increment of a HINCRBY and zero for any other.
	weights []int64
}

// verdict is what the replies of one transaction say.
type verdict struct {
	err error
	// code is the code of the refusal that dropped counts, empty for none.
	code string
	// lost is the sum of the increments that the server refused for good; refused is the number of commands.
	lost    int64
	refused int
	// retry is true when the set was not committed and a repeat may pass.
	retry bool
	// applied is true when the server refused MULTI but ran the commands that followed, outside a transaction: the set
	// is written as far as the server allowed and is not sent again.
	applied bool
}

// judge reads the replies of one transaction: MULTI, one reply for each queued command, EXEC.
//
// A set is dropped only for a refusal that concerns its own commands and that no later flush can cure: a command that
// the ACL refuses (NOPERM), a key of another type (WRONGTYPE) or a command that is wrong (ERR), each when queued after
// an accepted MULTI. Everything else fails the flush and leaves the set to the next one: a failed login (NOAUTH,
// WRONGPASS), a refusal of MULTI or EXEC themselves (an ACL that misses them is an outage of every set), a server that
// cannot serve now (LOADING, OOM, READONLY, MOVED) and any code this table does not know.
func judge(replies []valkey.ValkeyResult, weights []int64) verdict {
	if replies[0].Error() != nil {
		return judgeMultiRefused(replies, weights)
	}

	execErr := replies[len(replies)-1].Error()
	if execErr == nil {
		return judgeCommitted(replies[len(replies)-1], weights)
	}

	for _, reply := range replies[1 : len(replies)-1] {
		code, replied := replyCodeOf(reply.Error())
		if !replied || code == codeExecAbort {
			continue
		}

		if refusedForGood(code) {
			// refused for good before anything ran: the whole set is lost
			var total int64
			for _, weight := range weights {
				total += weight
			}

			return verdict{code: code, lost: total, refused: len(weights)}
		}

		return verdict{retry: true, err: replyOnly(reply.Error())}
	}

	// a connection that broke, a deadline, or EXEC itself refused: nothing is known to be applied for the first, and
	// nothing is applied for the others
	return verdict{retry: true, err: execCause(execErr)}
}

// execCause is [replyOnly] of the failure of EXEC. A server that refuses EXEC by ACL answers EXECABORT and names the
// NOPERM in its text; the class that the operator needs is NOPERM.
func execCause(err error) error {
	code, replied := replyCodeOf(err)
	if replied && code == codeExecAbort && strings.Contains(err.Error(), codeNoPerm) {
		return &replyError{code: codeNoPerm}
	}

	return replyOnly(err)
}

// judgeMultiRefused reads the replies of a transaction whose MULTI the server refused: a failed login or a refusal of
// MULTI itself. The set is repeated. The exception is a server that ran the commands after it (an ACL that refuses
// MULTI only): they were applied outside a transaction, so the set is not sent again, and the flush fails. The records
// of a set are folded into commands, so a command that failed there cannot be sent alone without risking the commands
// that applied: every command that answered an error counts as lost, whatever the code, and is logged.
func judgeMultiRefused(replies []valkey.ValkeyResult, weights []int64) verdict {
	out := verdict{err: replyOnly(replies[0].Error())}
	commands := replies[1 : len(replies)-1]

	for _, reply := range commands {
		if reply.Error() != nil {
			continue
		}

		queued, err := reply.ToString()
		if err != nil || queued != "QUEUED" {
			out.applied = true
		}
	}

	if !out.applied {
		// nothing ran: the counts are not lost
		return verdict{retry: true, err: out.err}
	}

	for i, reply := range commands {
		err := reply.Error()
		if err == nil {
			continue
		}

		if out.refused == 0 {
			out.code = failureCode(err)
		}

		out.lost += weights[i]
		out.refused++
	}

	return out
}

// failureCode is the code of the reply of a failed command, or a class word when the server did not reply.
func failureCode(err error) string {
	if code, replied := replyCodeOf(err); replied {
		return code
	}

	return "UNAVAILABLE"
}

// judgeCommitted counts the commands of a committed transaction that failed when they ran (WRONGTYPE on a key that
// holds another type): the server applied the others, so the set is done and the failed counts are lost.
func judgeCommitted(exec valkey.ValkeyResult, weights []int64) verdict {
	elems, err := exec.ToArray()
	if err != nil || len(elems) != len(weights) {
		// not an answer of a transaction: unknown what was applied
		return verdict{retry: true, err: ErrUnavailable}
	}

	var out verdict

	for i, elem := range elems {
		code, replied := replyCodeOf(elem.Error())
		if !replied {
			continue
		}

		if out.refused == 0 {
			out.code = code
		}

		out.lost += weights[i]
		out.refused++
	}

	return out
}

// codeExecAbort is the reply of EXEC for a transaction that a refused command discarded.
const codeExecAbort = "EXECABORT"

// codeNoPerm is the reply of a command that the ACL of the user refuses.
const codeNoPerm = "NOPERM"

func replyCodeOf(err error) (string, bool) {
	if err == nil {
		return "", false
	}

	if _, replied := valkey.IsValkeyErr(err); !replied {
		return "", false
	}

	return replycode.Of(err.Error()), true
}

// refusedForGood says whether the reply of a queued command is a refusal that no later flush cures.
func refusedForGood(code string) bool {
	switch code {
	case codeNoPerm, "WRONGTYPE", "ERR":
		return true
	}

	return false
}

// causeOf names the class of a refusal for the log: the code only.
func causeOf(code string) string {
	switch code {
	case codeNoPerm:
		return "a missing permission"
	case "WRONGTYPE":
		return "a key of another type"
	}

	return "a command the server refuses"
}

// lossTally is what a flush dropped for good.
type lossTally struct {
	code string
	lost int64
	cmds int
}

func (t *lossTally) add(res verdict) {
	if res.refused == 0 {
		return
	}

	if t.cmds == 0 {
		t.code = res.code
	}

	t.lost += res.lost
	t.cmds += res.refused
}

// noteDropped counts the lost increments and logs when a flush first drops some, when the code changes, and when a
// flush drops none again. The record holds the code and the numbers, never a key or a flag set.
func (e *Exporter) noteDropped(ctx context.Context, lost lossTally) {
	e.dropped.Add(lost.lost)

	e.mu.Lock()
	changed := lost.code != e.droppedCode
	e.droppedCode = lost.code
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if lost.cmds > 0 {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter drops counts that Valkey refuses for good",
			slog.String("code", lost.code),
			slog.String("cause", causeOf(lost.code)),
			slog.Int("commands", lost.cmds),
			slog.Int64("counts", lost.lost),
			slog.Int64("total", e.dropped.Load()),
		)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter drops no counts again")
}

// open makes the client when there is none; the caller holds the lock.
func (e *Exporter) open() error {
	if e.closed {
		return ErrClosed
	}

	if e.client != nil {
		return nil
	}

	client, err := e.Dial()
	if err != nil {
		return fmt.Errorf("valkeyexporter: connect: %w", err)
	}

	e.client = client

	return nil
}

func (e *Exporter) clockNow() time.Time {
	if e.Now != nil {
		return e.Now()
	}

	return clock.Now()
}

// layout is the key layout of the exporter's prefix, the one the reader package uses.
func (e *Exporter) layout() (layout.Layout, error) {
	keys, err := layout.New(e.KeyPrefix)
	if err != nil {
		return layout.Layout{}, fmt.Errorf("valkeyexporter: %w", err)
	}

	return keys, nil
}

// transaction builds the commands of one flag set between MULTI and EXEC. All its keys carry the hash tag of the flag
// set, so they are one cluster slot.
func (e *Exporter) transaction(
	client valkey.Client, keys layout.Layout, name string, set *usagefold.Set, now time.Time,
) group {
	out := group{name: name, cmds: []valkey.Completed{client.B().Multi().Build()}}

	add := func(cmd valkey.Completed, weight int64) {
		out.cmds = append(out.cmds, cmd)
		out.weights = append(out.weights, weight)
	}

	horizon := e.LastUsedRetention
	cutoff := usagefold.Cutoff(now, horizon)

	for _, held := range set.KeyedBuckets(keys, name) {
		for _, flag := range held.FlagKeys() {
			add(client.B().Hincrby().Key(held.Key).Field(flag).Increment(held.Counts[flag]).Build(), held.Counts[flag])
		}

		add(client.B().Expireat().Key(held.Key).Timestamp(held.ExpireAt.Unix()).Build(), 0)
	}

	lastKey := keys.LastKey(name)
	members := client.B().Zadd().Key(lastKey).Gt().ScoreMember()

	for _, flag := range set.FlagKeys() {
		members = members.ScoreMember(float64(set.Last[flag]), flag)
	}

	add(members.Build(), 0)

	if horizon <= 0 {
		// never prune: a ttl that a replica of an older setting put back goes with every flush
		add(client.B().Persist().Key(lastKey).Build(), 0)
	} else {
		add(client.B().Zremrangebyscore().Key(lastKey).Min("-inf").Max("("+strconv.FormatInt(cutoff, 10)).Build(), 0)
		add(client.B().Expireat().Key(lastKey).Timestamp(set.LastExpireAt.Unix()).Build(), 0)
	}

	out.cmds = append(out.cmds, client.B().Exec().Build())

	return out
}

// replyError is the error of a command that the server answered. It keeps the code word of the reply only: the text of
// a reply can hold a key name (an ACL refusal names the key, and so the flag set) or an address (MOVED).
type replyError struct{ code string }

func (e *replyError) Error() string { return "valkeyexporter: store replied " + e.code }

// replyOnly reduces the error of a command. A reply of the server is reduced to its code word (NOPERM, MOVED,
// WRONGTYPE, ERR) and the end of a context is kept; any other failure (the error of the client holds the address of the
// server) is [ErrUnavailable].
func replyOnly(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	if _, replied := valkey.IsValkeyErr(err); replied {
		return &replyError{code: replycode.Of(err.Error())}
	}

	return ErrUnavailable
}
