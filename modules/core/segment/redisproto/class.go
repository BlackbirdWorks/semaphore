package redisproto

import (
	"context"
	"errors"
	"net"
)

// Class is the kind of failure of a call.
type Class uint8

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

// AnsweredError is the text of a failure in which the store answered with an error about one set: the store works (see
// [segment.IsStoreAnswered]). The sentinels ErrServer and ErrProtocol of the providers are of this type.
type AnsweredError string

// Error implements error.
func (e AnsweredError) Error() string { return string(e) }

// StoreAnswered implements the interface of [segment.IsStoreAnswered].
func (AnsweredError) StoreAnswered() bool { return true }

// Call is what a provider knows about the end of a call when it classifies an error.
type Call struct {
	// Caller is the error of the context of the caller (nil while it runs).
	Caller error
	// Timer is the error of the context of the call itself, the one that holds the timeout of the provider.
	Timer error
	// Closed tells that the provider was shut down.
	Closed bool
}

// Reading is what the provider found out about an error by looking at its client library.
type Reading struct {
	// Protocol: the reply of the store is not the one that the command returns.
	Protocol bool
	// Reply: the store answered with an error reply (no permission, wrong key type, loading, cluster down).
	Reply bool
}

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
//   - the timeout of the provider passed while the caller was still waiting, or a network timeout: [ClassTimeout];
//   - an error reply of the store: [ClassServer];
//   - anything else (a lost or refused connection): [ClassUnavailable].
func Classify(err error, call Call, reading Reading) Class {
	switch {
	case call.Caller != nil, endedBy(err, call, context.Canceled):
		return ClassCanceled
	case reading.Protocol:
		return ClassProtocol
	case endedBy(err, call, context.DeadlineExceeded):
		return ClassTimeout
	}

	netErr, isNet := errors.AsType[net.Error](err)
	if isNet && netErr.Timeout() {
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

// CallerDeadline tells whether the error of the context of the caller is a deadline that passed (and not a cancel).
// The class of such a call is still [ClassCanceled]; the error says which of the two it was.
func CallerDeadline(ctxErr error) bool {
	return errors.Is(ctxErr, context.DeadlineExceeded)
}
