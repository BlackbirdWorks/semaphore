package valkeysegment

import (
	"context"
	"errors"
	"fmt"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
)

// The observability types are the ones of package segmentcall, which the go-redis provider shares too, so one
// metrics wiring serves both.
type (
	// Class is the kind of failure of a call.
	Class = segmentcall.Class
	// Observation describes one call of Contains.
	Observation = segmentcall.Observation
	// Observer receives one Observation per call of Contains that reached the provider.
	Observer = segmentcall.Observer
	// Counters is an Observer that counts with atomics.
	Counters = segmentcall.Counters
	// Layout is how the members of a segment are stored.
	Layout = segment.Layout
	// MissingKey is what a lookup of a set segment becomes when the key of the set does not exist.
	MissingKey = segment.MissingKey
	// SegmentOptions says where the members of one segment are.
	SegmentOptions = redisproto.SegmentOptions
)

// The classes, the layouts and the missing key modes, as in package segmentcall.
const (
	ClassNone        = segmentcall.ClassNone
	ClassCanceled    = segmentcall.ClassCanceled
	ClassTimeout     = segmentcall.ClassTimeout
	ClassUnavailable = segmentcall.ClassUnavailable
	ClassServer      = segmentcall.ClassServer
	ClassProtocol    = segmentcall.ClassProtocol

	LayoutSet  = segment.LayoutSet
	LayoutKeys = segment.LayoutKeys

	MissingUnknown   = segment.MissingUnknown
	MissingNotMember = segment.MissingNotMember
)

var (
	// ErrCanceled is wrapped by a LookupError of ClassCanceled: the caller left. It matches [context.Canceled].
	ErrCanceled = newContextError("valkey segment: context ended", context.Canceled)
	// ErrTimeout is wrapped by a LookupError of ClassTimeout: the timeout of the provider passed. It matches
	// [context.DeadlineExceeded].
	ErrTimeout = newContextError("valkey segment: timeout", context.DeadlineExceeded)
	// ErrCallerDeadline is wrapped by a LookupError of ClassCanceled when the deadline of the caller passed: the
	// caller's affair, not a failure of the store. It matches [context.DeadlineExceeded], not ErrTimeout.
	ErrCallerDeadline = newContextError("valkey segment: the deadline of the caller passed", context.DeadlineExceeded)
	// ErrUnavailable is wrapped by a LookupError of ClassUnavailable.
	ErrUnavailable = errors.New("valkey segment: store unavailable")
	// ErrServer is wrapped by a LookupError of ClassServer.
	ErrServer = answeredError{"valkey segment: store returned an error"}
	// ErrProtocol is wrapped by a LookupError of ClassProtocol.
	ErrProtocol = answeredError{"valkey segment: unexpected reply"}
	// ErrInvalidOptions is wrapped by the error of New and Dial for options that cannot work.
	ErrInvalidOptions = errors.New("valkey segment: invalid options")
	// ErrClosed is returned by a call after Shutdown.
	ErrClosed = errors.New("valkey segment: closed")
	// ErrNoVersionKey is returned by Version for a segment that has no SegmentOptions.VersionKey.
	ErrNoVersionKey = fmt.Errorf("%w: %s segment: no version key is configured", segment.ErrNoVersion, "valkey")
	// ErrSnapshotLayout is yielded by Members for a segment of LayoutKeys: a snapshot of the keys layout would need
	// SCAN over the whole keyspace of the node (and of every node of a cluster), see Members.
	ErrSnapshotLayout = errors.New("valkey segment: the snapshot mode needs the set layout")
	// ErrNilClient is returned by New and Dial for a nil client or nil options.
	ErrNilClient = errors.New("valkey segment: nil client")
	// ErrInit is wrapped, with the sentinel of the class, by the error of Init.
	ErrInit = errors.New("valkey segment: init failed")

	errNegativeTimeout   = errors.New("timeout is negative")
	errConnWriteTimeout  = errors.New("conn write timeout must be from 1s to 1m")
	errNegativeMaxID     = errors.New("max id bytes is negative")
	errInvalidMissing    = errors.New("missing key must be unknown or notMember")
	errInvalidName       = errors.New("invalid segment name")
	errNegativeBlocking  = errors.New("blocking pipeline is negative")
	errInvalidPipelining = errors.New("pipelining must be always or auto")
	errInvalidLayout     = errors.New("layout must be set or keys")
)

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
	return fmt.Sprintf("valkey segment: %s: %d of %d lookups failed", e.Class, e.Failed, e.Total)
}

// Unwrap returns the sentinel of the class, for [errors.Is].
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

// errorReplyOf is [valkeyerr.Reply] that leaves out the nil reply and also finds the error reply in an error that wraps it: the reads of the
// replies add the step that failed.
func errorReplyOf(err error) (*valkey.ValkeyError, bool) {
	reply, ok := errors.AsType[*valkey.ValkeyError](err)

	return reply, ok && reply != valkey.Nil
}
