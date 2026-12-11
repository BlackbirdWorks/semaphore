package dynamosegment

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

var (
	// ErrCanceled is wrapped by a LookupError of ClassCanceled: the caller left. It matches [context.Canceled].
	ErrCanceled = newContextError("dynamodb segment: context ended", context.Canceled)
	// ErrTimeout is wrapped by a LookupError of ClassTimeout: the timeout of the provider passed. It matches
	// [context.DeadlineExceeded].
	ErrTimeout = newContextError("dynamodb segment: timeout", context.DeadlineExceeded)
	// ErrCallerDeadline is wrapped by a LookupError of ClassCanceled when the deadline of the caller passed.
	ErrCallerDeadline = newContextError("dynamodb segment: the deadline of the caller passed", context.DeadlineExceeded)
	// ErrUnavailable is wrapped by a LookupError of ClassUnavailable: no answer, a throttle, a server error, keys that
	// stayed unprocessed.
	ErrUnavailable = errors.New("dynamodb segment: store unavailable")
	// ErrServer is wrapped by a LookupError of ClassServer: the service refused the request (no permission, no table).
	ErrServer = errServer

	// ErrProtocol is wrapped by a LookupError of ClassProtocol: an item that is not what the table model says.
	ErrProtocol = errProtocol

	// ErrInvalidOptions is wrapped by the error of New for options that cannot work.
	ErrInvalidOptions = errors.New("dynamodb segment: invalid options")
	// ErrClosed is returned by a call after Shutdown.
	ErrClosed = errors.New("dynamodb segment: closed")
	// ErrNoVersionKey is returned by Version for a segment that has no version to follow.
	ErrNoVersionKey = fmt.Errorf("%w: dynamodb segment: no version key and no metadata item", segment.ErrNoVersion)
	// ErrSnapshotLayout is returned for the snapshot mode and the read of the members of the keys layout: its members
	// are the partition keys of items, which are not listed from the relay.
	ErrSnapshotLayout = errors.New("dynamodb segment: the snapshot mode needs the set layout")
	// ErrBadMeta is the cause of a metadata item that cannot be read; it names the segment, never an item.
	ErrBadMeta = errors.New("dynamodb segment: the segment metadata is malformed")
)

// The answered errors: the store works, it refused (see [segment.IsStoreAnswered]).
var (
	errServer   = answeredError{"dynamodb segment: the store refused the request"}
	errProtocol = answeredError{"dynamodb segment: unexpected item"}
)

// answeredError is the class of a failure in which the store answered with an error: the store works (see
// [segment.IsStoreAnswered]).
type answeredError struct{ redisproto.AnsweredError }

// LookupError is the error of a call that could not answer all its lookups. It holds the class and the counts only.
type LookupError struct {
	// Class is the most severe class among the failures of the call.
	Class Class
	// CallerDeadline tells that a ClassCanceled call ended because the deadline of the caller passed (not a cancel).
	CallerDeadline bool
	// Failed is the number of lookups left Unknown by a failure.
	Failed int
	// Total is the number of lookups of the call.
	Total int
}

// Error implements error.
func (e *LookupError) Error() string {
	return fmt.Sprintf("dynamodb segment: %s: %d of %d lookups failed", e.Class, e.Failed, e.Total)
}

// Unwrap returns the sentinel of the class, for [errors.Is].
func (e *LookupError) Unwrap() error { return sentinelOf(e.Class, e.CallerDeadline) }

func sentinelOf(class Class, callerDeadline bool) error {
	switch class {
	case ClassCanceled:
		if callerDeadline {
			return ErrCallerDeadline
		}

		return ErrCanceled
	case ClassTimeout:
		return ErrTimeout
	case ClassUnavailable:
		return ErrUnavailable
	case ClassServer:
		return errServer
	case ClassProtocol:
		return errProtocol
	case ClassNone:
	}

	return nil
}

// contextError is the sentinel of a context that ended: it matches the context error it stands for.
type contextError struct {
	cause error
	text  string
}

func newContextError(text string, cause error) *contextError {
	return &contextError{text: text, cause: cause}
}

// Error implements error.
func (e *contextError) Error() string { return e.text }

// Unwrap implements the interface of [errors.Unwrap].
func (e *contextError) Unwrap() error { return e.cause }

// throttled tells the error codes of DynamoDB that say "try again": the call counts as unavailable, not refused.
func throttled(code string) bool {
	switch code {
	case "ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded",
		"ThrottledException", "TooManyRequestsException", "InternalServerError", "ServiceUnavailable":
		return true
	}

	return false
}

// readingOf says what the error of the client is: an answer of the service that refuses the request is a reply.
func readingOf(err error) redisproto.Reading {
	api, ok := errors.AsType[smithy.APIError](err)

	return redisproto.Reading{Reply: ok && !throttled(api.ErrorCode())}
}

// segmentMissing tells the error of a segment that does not exist.
func segmentMissing(err error) bool { return errors.Is(err, segment.ErrSegmentMissing) }

// failureClass is the class of a failed read: the class of the call, or unavailable when the call itself worked and
// the service left the keys unprocessed after the re-asks.
func failureClass(class Class) Class {
	if class == ClassNone {
		return ClassUnavailable
	}

	return class
}
