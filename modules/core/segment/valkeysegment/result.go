package valkeysegment

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// result accumulates the outcome of the commands of one call.
type result struct {
	callerDl time.Time // the deadline of the caller: it is the caller's by deadline only once that instant passed
	answered int
	failed   int
	class    Class
	closed   bool // the provider was shut down when the call ended
	// callerBound: the deadline of the caller is no later than the deadline of the call, so a deadline that ended the
	// call is the caller's (decided from the contexts, never from which error reached the provider first)
	callerBound bool
	// budget: the deadline of ctx is the budget of the relay for this call ([segment.IsBudget]): a store that is too
	// slow for it is a timeout of the store, never an affair of the caller
	budget bool
	// deadlineRace: the call ended as ClassCanceled by the deadline of the caller before its context reported it
	deadlineRace bool
}

// reply is what the store answered to one step: the message, and the error of the command (an error reply or a
// transport error).
type reply struct {
	err error
	msg valkey.ValkeyMessage
}

// newResult starts the reading of the replies of one call.
func newResult(ctx, callCtx context.Context, closed bool) result {
	callerDl, hasCaller := ctx.Deadline()
	callDl, hasCall := callCtx.Deadline()

	budget := segment.IsBudget(ctx)

	return result{closed: closed, budget: budget, callerDl: callerDl,
		callerBound: !budget && hasCaller && hasCall && !callerDl.After(callDl)}
}

// isMalformed tells whether err is a parse or protocol error: not a transport or context error and not an error
// reply of the store.
func isMalformed(err error) bool {
	if err == nil {
		return false
	}

	//nolint:errcheck // reply value is unused; only the boolean match is checked
	_, isReply := valkeyerr.Reply(err)

	return !isReply && !isTransportErr(err)
}

// isTransportErr tells whether err is the end of the connection or of the context, or a failure to get one, see
// [redisproto.IsTransportErr]; the closed client and the missing address or slot of valkey-go are added.
func isTransportErr(err error) bool {
	return redisproto.IsTransportErr(err, valkey.ErrClosing, valkey.ErrNoAddr, valkey.ErrNoSlot)
}

// classify gives the class of an error of the call by the rule of [segmentcall.Classify].
func (r *result) classify(ctx, callCtx context.Context, err error) Class {
	//nolint:errcheck // reply value is unused; only the boolean match is checked
	_, isReply := valkeyerr.Reply(err)

	// the socket reports the deadline of the caller at that instant at the earliest: an error before it (the timeout of
	// the connection, which can be shorter) is the store's, however the deadlines are ordered
	//nolint:forbidigo // compares against Go runtime clock used by ctx.Deadline
	bound := r.callerBound && !time.Now().Before(r.callerDl)
	call := segmentcall.Call{Caller: r.callerErr(ctx), Timer: callCtx.Err(), Closed: r.closed, CallerBound: bound}
	class := segmentcall.Classify(err, call, segmentcall.Reading{Protocol: isMalformed(err), Reply: isReply})

	if class == ClassCanceled && call.Caller == nil && bound && segmentcall.DeadlineError(err, call) {
		r.deadlineRace = true
	}

	return class
}

// callerDeadline tells that a call that ended with class (the class of its failure, from [result.classify] or
// [result.fail]) ended as a class of the caller (ClassCanceled) because its deadline passed. Lookups and Init ask
// it the same way, with the class they decided.
func (r *result) callerDeadline(ctx context.Context, class Class) bool {
	return class == ClassCanceled && (segmentcall.CallerDeadline(r.callerErr(ctx)) || r.deadlineRace)
}

// callerErr is the error of the context of the caller. The end of the budget of the relay is not one: the relay
// bounds the call, so the store that did not answer in time is a timeout.
func (r *result) callerErr(ctx context.Context) error {
	err := ctx.Err()
	if err == nil || (r.budget && errors.Is(err, context.DeadlineExceeded)) {
		return nil
	}

	return fmt.Errorf("valkey segment: caller: %w", err)
}

func (r *result) fail(n int, class Class) {
	r.failed += n
	// keep the most severe class (the lowest value that is not none)
	if r.class == ClassNone || class < r.class {
		r.class = class
	}
}

// replyOf reads the result of one command.
func replyOf(res valkey.ValkeyResult) reply {
	msg, err := res.ToMessage()

	return reply{msg: msg, err: err}
}

// validateReplies checks the shape of every non-error reply without allocating.
// It reports false when any reply has an unexpected shape for its command.
func validateReplies(steps []step, replies []reply) bool {
	for i := range steps {
		if replies[i].err != nil {
			continue
		}

		var err error

		switch steps[i].kind {
		case kindMembers:
			err = validateMembers(replies[i].msg, steps[i].count())
		case kindSetExists, kindKey:
			_, err = flagOf(replies[i].msg)
		}

		if err != nil {
			return false
		}
	}

	return true
}

func validateMembers(msg valkey.ValkeyMessage, want int) error {
	items, err := msg.ToArray()
	if err != nil || len(items) != want {
		return ErrProtocol
	}

	for pos := range items {
		val, itemErr := items[pos].ToInt64()
		if itemErr != nil || (val != 0 && val != 1) {
			return ErrProtocol
		}
	}

	return nil
}

// read sets the states from the replies, in the order of the steps. A malformed reply anywhere in the call means
// the stream of the connection cannot be trusted: no answer of the call is kept. A transport error fails only the
// commands that got no reply (the ones before it were read whole, and so were the ones of a healthy cluster node).
func (r *result) read(ctx, callCtx context.Context, lookups []segment.Lookup, steps []step, replies []reply) {
	if len(replies) != len(steps) {
		r.fail(sent(steps), ClassProtocol)

		return
	}

	for i := range replies {
		if isMalformed(replies[i].err) {
			r.fail(sent(steps), ClassProtocol)

			return
		}
	}

	// a reply of the wrong shape anywhere means that nothing of the call is trusted, as a malformed one does
	if !validateReplies(steps, replies) {
		r.fail(sent(steps), ClassProtocol)

		return
	}

	for i, each := range steps {
		switch each.kind {
		case kindKey:
			r.readKey(ctx, callCtx, &each, lookups, &replies[i])
		case kindMembers:
			var exists *reply
			if i > 0 && steps[i-1].kind == kindSetExists {
				exists = &replies[i-1]
			}

			r.readMembers(ctx, callCtx, &each, lookups, &replies[i], exists)
		case kindSetExists:
		}
	}
}

// sent is the number of lookups that a call put on the wire.
func sent(steps []step) int {
	total := 0

	for i := range steps {
		if steps[i].kind != kindSetExists {
			total += steps[i].count()
		}
	}

	return total
}

func flag(res valkey.ValkeyResult) (bool, error) {
	val, err := res.ToInt64() // an integer reply only: AsInt64 would also read a bulk string
	if err != nil {
		return false, fmt.Errorf("read flag reply: %w", err)
	}

	return flagValue(val)
}

// parseMembers reads the reply of an SMISMEMBER of want ids: an array of that many integers, each 0 or 1.
func parseMembers(res valkey.ValkeyResult, want int) ([]int64, error) {
	msg, err := res.ToMessage()
	if err != nil {
		return nil, fmt.Errorf("read members reply: %w", err)
	}

	return membersOf(msg, want)
}

func flagOf(msg valkey.ValkeyMessage) (bool, error) {
	val, err := msg.ToInt64()
	if err != nil {
		return false, ErrProtocol
	}

	return flagValue(val)
}

func flagValue(val int64) (bool, error) {
	if val != 0 && val != 1 {
		return false, ErrProtocol
	}

	return val == 1, nil
}

// membersOf reads an array message of want integers, each 0 or 1. valkey-go has no public way to tell a RESP array
// from a RESP set (IsArray and ToArray accept both), so a set reply of the right length and values is read as the
// array it stands for. A wrong length, a null, a string or a value other than 0 or 1 is a protocol error.
func membersOf(msg valkey.ValkeyMessage, want int) ([]int64, error) {
	items, err := msg.ToArray()
	if err != nil || len(items) != want {
		return nil, ErrProtocol
	}

	replies := make([]int64, len(items))

	for pos := range items {
		replies[pos], err = items[pos].ToInt64() // an integer only: a null or a string is not a reply
		if err != nil || (replies[pos] != 0 && replies[pos] != 1) {
			return nil, ErrProtocol
		}
	}

	return replies, nil
}

func (r *result) readKey(ctx, callCtx context.Context, each *step, lookups []segment.Lookup, rep *reply) {
	if rep.err != nil {
		r.fail(1, r.classify(ctx, callCtx, rep.err))

		return
	}

	//nolint:errcheck // already validated by validateReplies
	flag, _ := flagOf(rep.msg)

	lookups[each.first].State = segment.NotMember
	if flag {
		lookups[each.first].State = segment.Member
	}

	r.answered++
}

func (r *result) readMembers(ctx, callCtx context.Context, each *step, lookups []segment.Lookup, mem, exists *reply) {
	if mem.err != nil {
		r.fail(each.count(), r.classify(ctx, callCtx, mem.err))

		return
	}

	// A member is certain whatever the key check says. A non-member needs the key to exist.
	known, keyExists := exists == nil, exists == nil

	if exists != nil {
		known = exists.err == nil
		if known {
			//nolint:errcheck // already validated by validateReplies
			keyExists, _ = flagOf(exists.msg)
		}
	}

	//nolint:errcheck // already validated by validateReplies
	items, _ := mem.msg.ToArray()

	for pos := range items {
		//nolint:errcheck // already validated by validateReplies
		val, _ := items[pos].ToInt64()
		idx := each.lookupIndex(pos)

		switch {
		case val == 1:
			lookups[idx].State = segment.Member
			r.answered++
		case known && keyExists:
			lookups[idx].State = segment.NotMember
			r.answered++
		case known:
			// the key is missing: the segment is not loaded, the lookup stays unknown and says why
			lookups[idx].Absent = true
		default:
			r.fail(1, r.classify(ctx, callCtx, exists.err))
		}
	}
}

// connectionFailed reports whether a reply is an error of the connection, not an answer of the store: the connection
// is not open yet.
func connectionFailed(replies []reply) bool {
	return slices.ContainsFunc(replies, func(rep reply) bool {
		if rep.err == nil {
			return false
		}

		//nolint:errcheck // reply value is unused; only the boolean match is checked
		_, answered := valkeyerr.Reply(rep.err)

		return !answered
	})
}
