package redissegment

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
)

// result accumulates the outcome of the commands of one call.
type result struct {
	ctx       context.Context //nolint:containedctx // the scratch of one call, never stored
	callCtx   context.Context //nolint:containedctx // the scratch of one call, never stored
	execErr   error
	malformed error // the first parse or protocol error of the call: no reply of the call is trusted
	answered  int
	failed    int
	class     Class
	closed    bool // the provider was shut down when the call ended
	// deadlineRace: the call ended as ClassCanceled by the deadline of the caller before its context reported it
	deadlineRace bool
}

// isMalformed tells whether err is a parse or protocol error: not a transport, context or connection error and not
// an error reply of the store.
func isMalformed(err error) bool {
	if err == nil {
		return false
	}

	_, isReply := errors.AsType[redis.Error](err)

	return !isReply && !isTransportErr(err)
}

// newResult starts the outcome of a pipeline. An error of Exec that is a parse or protocol error means the stream
// cannot be trusted, and nothing of the call is kept. The unit is the whole call, whatever the client: a cluster
// client has one batch per node and returns the first error, and a standalone one stamps the error on the commands
// that follow. Keeping the call whole makes both behave alike. See also scan.
func newResult(ctx, callCtx context.Context, closed bool, execErr error) result {
	res := result{ctx: ctx, callCtx: callCtx, execErr: execErr, closed: closed}
	res.note(execErr)

	return res
}

// note keeps the first parse or protocol error that it is given.
func (r *result) note(err error) {
	if r.malformed == nil && isMalformed(err) {
		r.malformed = err
	}
}

// scan looks at the error of every command of the call: Exec returns only the first error of a pipeline, and in a
// cluster an earlier error of another node can hide a parse error.
func (r *result) scan(scr *plan) {
	for i := range scr.groups {
		r.noteCmd(scr.groups[i].members)
		r.noteCmd(scr.groups[i].exists)
	}

	for i := range scr.keys {
		r.noteCmd(scr.keys[i].cmd)
	}
}

func (r *result) noteCmd(cmd *redis.Cmd) {
	if cmd != nil {
		r.note(cmd.Err())
	}
}

func (r *result) fail(n int, class Class) {
	r.failed += n
	r.noteClass(class)
}

// noteClass keeps the most severe class (the lowest value that is not none).
func (r *result) noteClass(class Class) {
	if r.class == ClassNone || class < r.class {
		r.class = class
	}
}

const (
	// shapeNone is the shape of a reply that is never recovered from a failed pipeline: the probes of Init.
	shapeNone = -2
	// shapeInt is the shape of an integer reply that is 0 or 1. A shape of zero or more is a list of that length of
	// such integers.
	shapeInt = -1
)

// validShape tells whether a reply value is the one a command of the shape returns.
func validShape(val any, shape int) bool {
	switch {
	case shape == shapeInt:
		_, ok := readInt(val)

		return ok
	case shape >= 0:
		replies, ok := val.([]any)
		if !ok || len(replies) != shape {
			return false
		}

		for _, reply := range replies {
			if _, valid := readInt(reply); !valid {
				return false
			}
		}

		return true
	}

	return false
}

// isTransportErr tells whether err is the end of the connection or of the context, or a failure to get a
// connection: see [redisproto.IsTransportErr]. The sentinels of go-redis v9 for a connection that cannot be had
// (ErrClosed, ErrPoolExhausted, ErrPoolTimeout) are added: they are all the exported errors of the client that are
// not replies of the store (ErrCrossSlot and ErrNoScript are replies). A parse error or any other protocol error is
// not.
func isTransportErr(err error) bool {
	return redisproto.IsTransportErr(err, redis.ErrClosed, redis.ErrPoolExhausted, redis.ErrPoolTimeout)
}

// completed tells whether a command that carries an error got its reply before the pipeline failed. go-redis reads
// the replies in order: a command read before a transport error keeps its value and no error, the failing command
// and the ones after it get the error, and at the end of the call go-redis stamps the pipeline error on every
// command that has none, completed ones included. So a reply is kept only when all of these hold: the error of the
// command is the error of the pipeline, that error is a transport or context error (a parse or protocol error
// means the stream cannot be trusted, so nothing of the batch is kept), and the value is exactly what the command
// returns. A command whose own reply failed has a value that is not valid (zero, or a nil list): it is not kept.
func (r *result) completed(cmd *redis.Cmd, err error, shape int) bool {
	return r.execErr != nil && errors.Is(err, r.execErr) && isTransportErr(r.execErr) && validShape(cmd.Val(), shape)
}

// cmdErr returns the error of a command, or the pipeline error when the command has no reply.
func (r *result) cmdErr(cmd *redis.Cmd, shape int) error {
	if r.malformed != nil {
		return fmt.Errorf("redis segment: pipeline: %w", r.malformed)
	}

	if cmd == nil {
		return ErrProtocol
	}

	err := cmd.Err()
	if err != nil && !r.completed(cmd, err, shape) {
		return fmt.Errorf("redis segment: reply: %w", err)
	}

	if cmd.Val() == nil {
		if r.execErr != nil {
			return fmt.Errorf("redis segment: pipeline: %w", r.execErr)
		}

		return ErrProtocol
	}

	return nil
}

// classify gives the class of an error of the call by the rule of [segmentcall.Classify].
func (r *result) classify(err error) Class {
	_, isReply := errors.AsType[redis.Error](err)

	call := segmentcall.CallOf(r.ctx, r.callCtx, r.closed)
	class := segmentcall.Classify(err, call, segmentcall.Reading{Protocol: errors.Is(err, ErrProtocol), Reply: isReply})

	if class == ClassCanceled && call.Caller == nil && call.CallerBound && segmentcall.DeadlineError(err, call) {
		r.deadlineRace = true
	}

	return class
}

// callerDeadline tells that the call ended as a class of the caller (ClassCanceled) because its deadline passed. The
// end of the budget of the relay is not the deadline of the caller.
func (r *result) callerDeadline() bool {
	return r.class == ClassCanceled && (segmentcall.CallerDeadline(segmentcall.CallerErr(r.ctx)) || r.deadlineRace)
}

// sentinel is the sentinel of the error of a failed class; a ClassCanceled call says whether the caller's deadline
// passed.
func (r *result) sentinel(class Class) error {
	if class == ClassCanceled {
		if r.deadlineRace {
			return ErrCallerDeadline
		}

		return contextSentinel(segmentcall.CallerErr(r.ctx))
	}

	return (&LookupError{Class: class}).Unwrap()
}

// boolToInt is 1 for true.
func boolToInt(flag bool) int {
	if flag {
		return 1
	}

	return 0
}

// readInt returns the 0 or 1 of an integer reply.
func readInt(reply any) (int64, bool) {
	val, ok := reply.(int64)
	if !ok || val < 0 || val > 1 {
		return 0, false
	}

	return val, true
}

// keyCheck is what the EXISTS of a set key says.
type keyCheck struct {
	known  bool // false when the key was not checked or the check failed
	exists bool
}

// checkKey reads the EXISTS of the key of a set. With MissingNotMember a missing key is an empty segment, so the
// key counts as checked and existing: a non-member is a non-member whatever the key.
func (r *result) checkKey(grp *group) keyCheck {
	if grp.exists == nil {
		return keyCheck{known: true, exists: true}
	}

	err := r.cmdErr(grp.exists, shapeInt)
	if err != nil {
		r.noteClass(r.classify(err))

		return keyCheck{}
	}

	val, valid := readInt(grp.exists.Val())
	if !valid {
		r.noteClass(ClassProtocol)

		return keyCheck{}
	}

	return keyCheck{known: true, exists: val == 1}
}

func (r *result) readGroup(grp *group, lookups []segment.Lookup) {
	err := r.cmdErr(grp.members, len(grp.idx)+boolToInt(grp.scripted))
	if err != nil {
		r.fail(len(grp.idx), r.classify(err))

		return
	}

	replies, ok := grp.members.Val().([]any)
	want := len(grp.idx)

	if grp.scripted {
		want++ // the first reply of the script is the key check
	}

	if !ok || len(replies) != want {
		r.fail(len(grp.idx), ClassProtocol)

		return
	}

	for _, reply := range replies {
		if _, valid := readInt(reply); !valid {
			r.fail(len(grp.idx), ClassProtocol)

			return
		}
	}

	// A member is certain whatever the key check says. A non-member needs the key to exist.
	var check keyCheck

	if grp.scripted {
		exists, _ := readInt(replies[0])
		check = keyCheck{known: true, exists: exists == 1}
		replies = replies[1:]
	} else {
		check = r.checkKey(grp)
	}

	r.assign(grp, replies, check, lookups)
}

// assign sets the state of the lookups of a group from the replies and the key check.
func (r *result) assign(grp *group, replies []any, check keyCheck, lookups []segment.Lookup) {
	for pos, reply := range replies {
		val, _ := readInt(reply)

		switch {
		case val == 1:
			lookups[grp.idx[pos]].State = segment.Member
			r.answered++
		case check.known && check.exists:
			lookups[grp.idx[pos]].State = segment.NotMember
			r.answered++
		case check.known:
			// the key is missing: the segment is not loaded, the lookup stays unknown and says why
			lookups[grp.idx[pos]].Absent = true
		default:
			r.failed++
		}
	}
}

func (r *result) readKey(step *keyStep, lookups []segment.Lookup) {
	err := r.cmdErr(step.cmd, shapeInt)
	if err != nil {
		r.fail(1, r.classify(err))

		return
	}

	val, ok := readInt(step.cmd.Val())
	if !ok {
		r.fail(1, ClassProtocol)

		return
	}

	if val == 1 {
		lookups[step.idx].State = segment.Member
	} else {
		lookups[step.idx].State = segment.NotMember
	}

	r.answered++
}
