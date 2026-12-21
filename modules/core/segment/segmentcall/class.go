// Package segmentcall is what every segment provider shares about one call to its store: the failure classes and the
// rule that classifies an error, the observation of a call and the counters that count it. It names no store and no
// client library, so the Redis-protocol providers and the DynamoDB provider use the same classes and the same metrics.
package segmentcall

import (
	"context"
	"errors"
	"net"
)

const (
	// ClassNone means no failure.
	ClassNone Class = iota
	// ClassCanceled means the call ended by the affair of its caller: its context was cancelled (the client is gone,
	// the process is shutting down) or its deadline passed, or the provider was shut down during the call. The store
	// did nothing wrong: it is neither a timeout nor a failure of the store, and it does not change the health of
	// the provider. The error satisfies [errors.Is] with [context.Canceled] for a cancel and with
	// [context.DeadlineExceeded] for a deadline of the caller.
	ClassCanceled
	// ClassTimeout means the store was too slow: the per-call timeout of the provider passed while the caller was
	// still waiting, or a network timeout. It counts as a failure of the store. A deadline that came from the
	// caller is [ClassCanceled]. The error satisfies [errors.Is] with [context.DeadlineExceeded].
	ClassTimeout
	// ClassUnavailable means the store could not be reached or the connection broke.
	ClassUnavailable
	// ClassServer means the store answered with an error (no permission, wrong key type, loading, cluster down).
	ClassServer
	// ClassProtocol means the store answered with a reply that is not the one the command returns.
	ClassProtocol

	numClasses
)

// Class is the kind of failure of a call.
type Class uint32

// AnsweredError is the text of a failure in which the store answered with an error about one set: the store works (see
// [segment.IsStoreAnswered]). The sentinels ErrServer and ErrProtocol of the providers are of this type.
type AnsweredError string

// Call is what a provider knows about the end of a call when it classifies an error.
type Call struct {
	// Caller is the error of the context of the caller (nil while it runs).
	Caller error
	// Timer is the error of the context of the call itself, the one that holds the timeout of the provider.
	Timer error
	// Closed tells that the provider was shut down.
	Closed bool
	// CallerBound tells that the deadline of the caller is no later than the deadline of the call: the call ended at
	// the deadline of the caller, whatever error reached the provider first (the deadline of the socket and the
	// context of the caller end at one instant, and the client reports either of them first).
	CallerBound bool
}

// Reading is what the provider found out about an error by looking at its client library.
type Reading struct {
	// Protocol: the reply of the store is not the one that the command returns.
	Protocol bool
	// Reply: the store answered with an error reply (no permission, wrong key type, loading, cluster down).
	Reply bool
	// Timeout: the client library reports a timeout of the call in its own error type (an API error that is no reply
	// of the store), as the DAX client does for the timeout of its socket.
	Timeout bool
}

// Classes lists the failure classes, ClassNone excluded.
func Classes() []Class {
	return []Class{ClassCanceled, ClassTimeout, ClassUnavailable, ClassServer, ClassProtocol}
}

// String implements [fmt.Stringer].
func (c Class) String() string {
	switch c {
	case ClassNone:
		return "none"
	case ClassCanceled:
		return "canceled"
	case ClassTimeout:
		return "timeout"
	case ClassUnavailable:
		return "unavailable"
	case ClassServer:
		return "server"
	case ClassProtocol:
		return "protocol"
	case numClasses:
		return "invalid"
	}

	return "invalid"
}

// Error implements error.
func (e AnsweredError) Error() string { return string(e) }

// StoreAnswered implements the interface of [segment.IsStoreAnswered].
func (AnsweredError) StoreAnswered() bool { return true }

// endedBy tells whether the error or one of the contexts of the call ended with cause.
func endedBy(err error, call Call, cause error) bool {
	return errors.Is(err, cause) || errors.Is(call.Timer, cause)
}

// Classify returns the class of the error of a call. The rule:
//
//   - the context of the caller ended (cancelled, or its deadline passed, also when both happened), a context of the
//     call was cancelled, or the error is [context.Canceled], or the provider was shut down and the error is a lost
//     connection: [ClassCanceled]. It is no timeout and no failure of the store;
//   - a reply that is not the one of the command: [ClassProtocol];
//   - the deadline of the caller bounded the call ([Call].CallerBound) and the error is the end of a deadline:
//     [ClassCanceled] whichever of the socket and the context reported it, so the class never depends on which
//     error came first (a [Reading].Timeout counts as the end of a deadline);
//   - the timeout of the provider passed while the caller was still waiting, or a network timeout: [ClassTimeout];
//   - an error reply of the store: [ClassServer];
//   - anything else (a lost or refused connection): [ClassUnavailable].
func Classify(err error, call Call, reading Reading) Class {
	switch {
	case call.Caller != nil, endedBy(err, call, context.Canceled):
		return ClassCanceled
	case reading.Protocol:
		return ClassProtocol
	case call.CallerBound && (DeadlineError(err, call) || reading.Timeout):
		return ClassCanceled
	case endedBy(err, call, context.DeadlineExceeded), reading.Timeout:
		return ClassTimeout
	}

	if isNetTimeout(err) {
		return ClassTimeout
	}

	switch {
	case reading.Reply:
		return ClassServer
	case call.Closed:
		return ClassCanceled
	}

	return ClassUnavailable
}

func isNetTimeout(err error) bool {
	netErr, isNet := errors.AsType[net.Error](err)

	return isNet && netErr.Timeout()
}

// DeadlineError tells whether the error is the end of a deadline: [context.DeadlineExceeded], a network timeout, or
// a call context that ended by its deadline.
func DeadlineError(err error, call Call) bool {
	return endedBy(err, call, context.DeadlineExceeded) || isNetTimeout(err)
}

// CallerDeadline tells whether the error of the context of the caller is a deadline that passed (and not a cancel).
// The class of such a call is still [ClassCanceled]; the error says which of the two it was.
func CallerDeadline(ctxErr error) bool {
	return errors.Is(ctxErr, context.DeadlineExceeded)
}
