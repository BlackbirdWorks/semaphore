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
	// ClassCanceled means the caller left: its context was cancelled (the client is gone, the process is shutting
	// down) or the provider was shut down during the call. The store did nothing wrong: it is neither a timeout nor
	// a failure of the store, and it does not change the health of the provider. The error satisfies
	// [errors.Is] with [context.Canceled].
	ClassCanceled
	// ClassTimeout means a deadline passed: the per-call timeout of the provider, the deadline of the context of
	// the caller, or a network timeout. The store was too slow; it counts as a failure of the store. The error
	// satisfies [errors.Is] with [context.DeadlineExceeded].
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

// Sentinel is an error with a fixed text that also matches another error with [errors.Is]: the sentinel of a class
// matches the error of the context that the class stands for.
type Sentinel struct {
	cause error
	text  string
}

// NewSentinel returns a sentinel with the text, that matches cause.
func NewSentinel(text string, cause error) *Sentinel { return &Sentinel{text: text, cause: cause} }

// Error implements error.
func (s *Sentinel) Error() string { return s.text }

// Unwrap returns the error that the sentinel matches.
func (s *Sentinel) Unwrap() error { return s.cause }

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
	return errors.Is(err, cause) || errors.Is(call.Caller, cause) || errors.Is(call.Timer, cause)
}

// Classify returns the class of the error of a call. The rule:
//
//   - the caller left (a context of the call was cancelled, or the error is [context.Canceled]), or the provider was
//     shut down and the error is a lost connection: [ClassCanceled]. It is not a timeout and not a failure of the store;
//   - a reply that is not the one of the command: [ClassProtocol];
//   - a deadline passed (the one of the call, the one of the caller's context, or a network timeout): [ClassTimeout];
//   - an error reply of the store: [ClassServer];
//   - anything else (a lost or refused connection): [ClassUnavailable].
func Classify(err error, call Call, reading Reading) Class {
	switch {
	case endedBy(err, call, context.Canceled):
		return ClassCanceled
	case reading.Protocol:
		return ClassProtocol
	case endedBy(err, call, context.DeadlineExceeded):
		return ClassTimeout
	}

	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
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

// ClassOfContext is the class of a call that did not start because its context had ended already: [ClassCanceled]
// for a cancel, [ClassTimeout] for a deadline that passed. Nothing was sent, so it says nothing of the store.
func ClassOfContext(ctxErr error) Class {
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return ClassTimeout
	}

	return ClassCanceled
}
