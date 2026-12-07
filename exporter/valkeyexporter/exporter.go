package valkeyexporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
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

	// dropped is the number of counts (the sum of the increments) lost to a refusal for good.
	dropped atomic.Int64
	mu      sync.Mutex
	closed  bool
}

// rounds is the number of times a flag set whose write may pass is sent in one flush: the first time and one repeat.
const rounds = 2

// Dropped is the sum of the counts that this exporter lost for good since it was built: the increments that the
// server refused with an error that a repeat cannot cure (WRONGTYPE, NOPERM, a command that is not allowed). They are
// never sent again, so that one bad key cannot make every later flush fail.
func (e *Exporter) Dropped() int64 { return e.dropped.Load() }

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
		return nil
	}

	keys, err := e.layout()
	if err != nil {
		return err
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
		return nil
	}

	return e.flush(ctx, keys, batch, now)
}

// flush writes each flag set as one transaction (MULTI, the commands, EXEC) each as one pipeline. A set that the server
// did not commit and that may pass (a connection that broke, a server that is loading) is sent again once, alone: a
// committed set never is. A set that the server refuses for good is dropped and counted.
func (e *Exporter) flush(ctx context.Context, keys layout.Layout, batch usagefold.Batch, now time.Time) error {
	e.mu.Lock()
	err := e.open()
	client := e.client
	e.mu.Unlock()

	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	var (
		lost    lossTally
		first   error
		pending = batch.SetNames()
	)

	for round := 0; round < rounds && len(pending) > 0; round++ {
		var failed error

		pending, failed = e.round(ctx, client, keys, batch, pending, now, &lost)
		first = cmpErr(first, failed)
	}

	e.noteDropped(ctx, lost)

	if len(pending) > 0 {
		return fmt.Errorf("%w: %d of %d flag sets not written: %w", ErrBatch, len(pending), len(batch.Sets), first)
	}

	return nil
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
	now time.Time, lost *lossTally,
) ([]string, error) {
	var (
		retry []string
		first error
	)

	// one pipeline for each flag set: on a cluster the commands of one call must share a slot, and a transaction's keys
	// do (the hash tag of the flag set)
	for _, name := range pending {
		held := e.transaction(client, keys, name, batch.Sets[name], now)
		verdict := judge(client.DoMulti(ctx, held.cmds...), held.weights)

		lost.add(verdict)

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
}

// judge reads the replies of one transaction: MULTI, one reply for each queued command, EXEC.
func judge(replies []valkey.ValkeyResult, weights []int64) verdict {
	execErr := replies[len(replies)-1].Error()
	if execErr == nil {
		return judgeCommitted(replies[len(replies)-1], weights)
	}

	cause := execErr

	for _, reply := range replies[:len(replies)-1] {
		if code, replied := replyCodeOf(reply.Error()); replied && code != codeExecAbort {
			cause = reply.Error()

			break
		}
	}

	code, replied := replyCodeOf(cause)
	if !replied || retryable(code) {
		// a connection that broke, a deadline or a server that cannot serve now: nothing is known to be applied for the
		// first, and nothing is applied for the others
		return verdict{retry: true, err: replyOnly(cause)}
	}

	// refused for good before anything ran: the whole set is lost
	var total int64
	for _, weight := range weights {
		total += weight
	}

	return verdict{code: code, lost: total, refused: len(weights)}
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

func replyCodeOf(err error) (string, bool) {
	if err == nil {
		return "", false
	}

	if _, replied := valkey.IsValkeyErr(err); !replied {
		return "", false
	}

	return replycode.Of(err.Error()), true
}

// retryable says whether a refusal can pass: the server is loading, busy, a replica, out of memory, or the slot moved.
func retryable(code string) bool {
	switch code {
	case "LOADING", "BUSY", "TRYAGAIN", "CLUSTERDOWN", "MASTERDOWN", "READONLY", "OOM", "MOVED", "ASK", "NOREPLICAS":
		return true
	}

	return false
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
			"the usage exporter drops counts that Valkey refuses for good (a key of another type, or a missing permission)",
			slog.String("code", lost.code),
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
