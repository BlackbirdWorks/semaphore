package valkeystore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
)

// The causes of a failed command. None holds text of the server or of the connection: an address, a user name or a
// refused value could be in it.
var (
	// ErrAuth is the cause of a server that refused the login (NOAUTH, WRONGPASS) or the command (NOPERM).
	ErrAuth = errors.New("valkey: the server refused the credentials or the command")
	// ErrUnavailable is the cause of a server that could not be reached or ended the connection.
	ErrUnavailable = errors.New("valkey: the server cannot be reached")
	// ErrLoading is the cause of a server that answered LOADING: it is still loading its dataset into memory, and a later
	// read finds it ready.
	ErrLoading = errors.New("valkey: the server is still loading its dataset")
	// ErrServer is the cause of any other error of the server (READONLY, CLUSTERDOWN, a busy script).
	ErrServer = errors.New("valkey: the server answered with an error")
	// ErrChanged is the cause of a value that grew while the store read it: the read is tried again.
	ErrChanged = errors.New("valkey: a value changed while it was read")
)

// refused reports whether the error of the server is one that a retry does not fix without a change of the setting or
// of the ACL of the user.
func refused(text string) bool {
	return strings.HasPrefix(text, "NOAUTH") || strings.HasPrefix(text, "WRONGPASS") ||
		strings.HasPrefix(text, "NOPERM")
}

// exhausted is the failure of a batch that was read for the last time: a value that still changed is the reason
// [objectstore.ReasonChanging], so that the log tells a hot key from a failing server. It keeps [ErrChanged] as its
// cause; every other error is returned as it is.
func exhausted(err error) error {
	if !errors.Is(err, ErrChanged) {
		return err
	}

	return &objectstore.FetchError{Err: ErrChanged, Reason: objectstore.ReasonChanging, Retryable: true}
}

// isWrongType reports whether the server answered that the key holds no string.
func isWrongType(err error) bool {
	reply, ok := replyOf(err)

	return ok && strings.HasPrefix(reply.Error(), "WRONGTYPE")
}

// replyOf returns the error answer of the server that err is or wraps; the nil answer of a missing key is none.
func replyOf(err error) (*valkey.ValkeyError, bool) {
	reply, ok := errors.AsType[*valkey.ValkeyError](err)

	return reply, ok && reply != valkey.Nil
}

// classify maps the error of a command to the results of [objectstore.ObjectStore]. No result holds an address, a user
// name or text of the server.
func classify(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return deadlineFailure()
	}

	if ctx.Err() != nil {
		return fmt.Errorf("classify read: %w", storekit.EndedFailure(ctx))
	}

	// the deadline of the socket is the deadline of the context, and it can fire before the context reports the end
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return deadlineFailure()
	}

	if fetch, own := errors.AsType[*objectstore.FetchError](err); own {
		return fetch // a failure of the store itself, with a cause of its own
	}

	answer := answerClass(err)
	if answer != nil {
		return answer
	}

	netErr, isNet := errors.AsType[net.Error](err)
	if isNet && netErr.Timeout() || errors.Is(err, context.DeadlineExceeded) {
		return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonTimeout, Retryable: true}
	}

	return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
}

// answerClass is the result for an error that is an answer of the server, or a refusal at the login; nil for any other
// error.
func answerClass(err error) error {
	reply, replied := replyOf(err)

	switch {
	case errors.Is(err, dialkit.ErrCredentials), replied && refused(reply.Error()):
		return &objectstore.FetchError{Err: ErrAuth, Reason: objectstore.ReasonDenied}
	case errors.Is(err, dialkit.ErrCertificate):
		return &objectstore.FetchError{Err: dialkit.ErrCertificate, Reason: objectstore.ReasonDenied}
	case replied && reply.IsLoading():
		return &objectstore.FetchError{Err: ErrLoading, Reason: objectstore.ReasonLoading, Retryable: true}
	case replied:
		return &objectstore.FetchError{Err: ErrServer, Reason: objectstore.ReasonError, Retryable: true}
	}

	return nil
}

// deadlineFailure is the result of a request that ran into its deadline: a timeout, whichever of the socket and the
// context reported it first.
func deadlineFailure() error {
	return &objectstore.FetchError{Err: context.DeadlineExceeded, Reason: objectstore.ReasonTimeout, Retryable: true}
}
