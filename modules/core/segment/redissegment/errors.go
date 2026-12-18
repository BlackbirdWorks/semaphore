package redissegment

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
)

// The types and the classes of package segmentcall, which the two Redis-protocol providers share. They
// are aliases, so a value is the same type in redissegment and in valkeysegment.
type (
	// Class is the kind of failure of a call.
	Class = segmentcall.Class
	// Observation describes one call of Contains.
	Observation = segmentcall.Observation
	// Observer receives one Observation per call of Contains.
	Observer = segmentcall.Observer
	// Stats is a snapshot of the counters of [Counters].
	Stats = segmentcall.Stats
	// Counters is an [Observer] that counts with atomics.
	Counters = segmentcall.Counters
)

// The failure classes.
const (
	ClassNone        = segmentcall.ClassNone
	ClassCanceled    = segmentcall.ClassCanceled
	ClassTimeout     = segmentcall.ClassTimeout
	ClassUnavailable = segmentcall.ClassUnavailable
	ClassServer      = segmentcall.ClassServer
	ClassProtocol    = segmentcall.ClassProtocol
)

// Classes lists the failure classes, ClassNone excluded.
func Classes() []Class { return segmentcall.Classes() }

var (
	// ErrCanceled is wrapped by a LookupError of ClassCanceled: the caller left. It matches [context.Canceled].
	ErrCanceled = newContextError("redis segment: context ended", context.Canceled)
	// ErrTimeout is wrapped by a LookupError of ClassTimeout: the timeout of the provider passed. It matches
	// [context.DeadlineExceeded].
	ErrTimeout = newContextError("redis segment: timeout", context.DeadlineExceeded)
	// ErrCallerDeadline is wrapped by a LookupError of ClassCanceled when the deadline of the caller passed: the
	// caller's affair, not a failure of the store. It matches [context.DeadlineExceeded], not ErrTimeout.
	ErrCallerDeadline = newContextError("redis segment: the deadline of the caller passed", context.DeadlineExceeded)
	// ErrUnavailable is wrapped by a LookupError of ClassUnavailable.
	ErrUnavailable = errors.New("redis segment: store unavailable")
	// ErrServer is wrapped by a LookupError of ClassServer.
	ErrServer = answeredError{"redis segment: store returned an error"}
	// ErrProtocol is wrapped by a LookupError of ClassProtocol.
	ErrProtocol = answeredError{"redis segment: unexpected reply"}

	// ErrInvalidOptions is wrapped by the errors of options that are not valid.
	ErrInvalidOptions = errors.New("redis segment: invalid options")
	// ErrClosed is returned by a call after Shutdown.
	ErrClosed = errors.New("redis segment: closed")
	// ErrContextTimeoutDisabled is wrapped by the error of New for a go-redis client without ContextTimeoutEnabled.
	ErrContextTimeoutDisabled = errors.New("redis segment: the client must set ContextTimeoutEnabled")
	// ErrSocketDeadlineDisabled is wrapped by the error of New and Dial for a go-redis client whose read or write
	// timeout is disabled: the socket then has no deadline, whatever the context says.
	ErrSocketDeadlineDisabled = errors.New("redis segment: the client must not disable its read and write timeouts")
	// ErrSocketTimeoutTooShort is wrapped by the error of New and Dial for a go-redis client whose read, write or dial
	// timeout is positive and below MinSocketTimeout: go-redis bounds its connection handshake by them.
	ErrSocketTimeoutTooShort = errors.New(
		"redis segment: the client's read, write and dial timeouts must be at least 1s")
	// ErrNoVersionKey is returned by Version for a segment that has no SegmentOptions.VersionKey.
	ErrNoVersionKey = fmt.Errorf("%w: %s segment: no version key is configured", segment.ErrNoVersion, "redis")
	// ErrSnapshotLayout is yielded by Members for a segment of LayoutKeys: a snapshot of the keys layout would need
	// SCAN over the whole keyspace of the node (and of every node of a cluster), see Members.
	ErrSnapshotLayout = errors.New("redis segment: the snapshot mode needs the set layout")
	// ErrNilClient is returned when the client is nil.
	ErrNilClient = errors.New("redis segment: nil client")

	errNegativeTimeout     = errors.New("timeout must not be negative")
	errNegativeMaxID       = errors.New("max id bytes must not be negative")
	errDeploymentPrimaries = errors.New("the cluster deployment and the finder of the primary go together")
	errDeploymentUnset     = errors.New("the deployment of the client must be stated")
	errInvalidName         = errors.New("invalid segment name")
	errInvalidLayout       = errors.New("invalid layout: want set or keys")
	errInvalidMissing      = errors.New("invalid missingKey: want unknown or notMember")
)

// LookupError is returned by Contains when at least one lookup could not be answered. It holds the class of the
// failure and counts only: never an id, a key or an address.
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
	return fmt.Sprintf("redis segment: %s: %d of %d lookups failed", e.Class, e.Failed, e.Total)
}

// Unwrap returns the sentinel of the class, so [errors.Is] with ErrTimeout works.
func (e *LookupError) Unwrap() error {
	switch e.Class {
	case ClassCanceled:
		if e.CallerDeadline {
			return ErrCallerDeadline
		}

		return ErrCanceled
	case ClassTimeout:
		return ErrTimeout
	case ClassUnavailable:
		return ErrUnavailable
	case ClassServer:
		return ErrServer
	case ClassProtocol:
		return ErrProtocol
	case ClassNone:
		return nil
	}

	return nil
}

// answeredError is the class of a failure in which the store answered with an error about one set: the store works
// (see [segment.IsStoreAnswered]).
type answeredError struct{ segmentcall.AnsweredError }

// contextSentinel is the sentinel of a context that ended: the deadline of the caller or a cancel.
func contextSentinel(ctxErr error) error {
	if segmentcall.CallerDeadline(ctxErr) {
		return ErrCallerDeadline
	}

	return ErrCanceled
}

// contextError is a sentinel with a text of its own that also matches the error of the context that it stands for, so
// that [errors.Is] with [context.Canceled] tells a cancel and with [context.DeadlineExceeded] a deadline.
type contextError struct {
	cause error
	text  string
}

func newContextError(text string, cause error) *contextError {
	return &contextError{text: text, cause: cause}
}

// Error implements error.
func (e *contextError) Error() string { return e.text }

// Unwrap returns the error of the context.
func (e *contextError) Unwrap() error { return e.cause }

// ReplyError is [ErrServer] with the code word of the error reply that made a command of Init fail ("NOPERM",
// "LOADING"), so that a caller can tell a refused permission from another server error. It matches [ErrServer] and
// reads like it: the code word is for [errors.As], never in the text, and the text of the reply is never kept.
type ReplyError string

// Error implements error.
func (ReplyError) Error() string { return ErrServer.Error() }

// Is matches [ErrServer].
func (ReplyError) Is(target error) bool { return target == ErrServer }
