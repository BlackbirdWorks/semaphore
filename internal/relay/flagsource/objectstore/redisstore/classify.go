package redisstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
)

// The causes of a failed command. None holds text of the server or of the connection: an address, a user name or a
// refused value could be in it.
var (
	// ErrAuth is the cause of a server that refused the login (NOAUTH, WRONGPASS) or the command (NOPERM).
	ErrAuth = errors.New("redis: the server refused the credentials or the command")
	// ErrUnavailable is the cause of a server that could not be reached or ended the connection.
	ErrUnavailable = errors.New("redis: the server cannot be reached")
	// ErrLoading is the cause of a server that answered LOADING: it is still loading its dataset into memory (after a
	// restart or the resync of a replica), and a later read finds it ready.
	ErrLoading = errors.New("redis: the server is still loading its dataset")
	// ErrServer is the cause of any other error of the server (READONLY, CLUSTERDOWN, TRYAGAIN, MASTERDOWN, a busy
	// script).
	ErrServer = errors.New("redis: the server answered with an error")
	// ErrChanged is the cause of a value that grew while the store read it: the read is tried again.
	ErrChanged = errors.New("redis: a value changed while it was read")
)

// refused reports whether the error of the server is one that a retry does not fix without a change of the setting or
// of the ACL of the user.
func refused(text string) bool {
	return strings.HasPrefix(text, "NOAUTH") || strings.HasPrefix(text, "WRONGPASS") ||
		strings.HasPrefix(text, "NOPERM")
}

// isLoading reports whether the error of the server is the answer of a server that is still loading its dataset.
func isLoading(text string) bool {
	return strings.HasPrefix(text, "LOADING")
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
	return redis.HasErrorPrefix(err, "WRONGTYPE")
}

// classify maps the error of a command to the results of [objectstore.ObjectStore]. No result holds an address, a user
// name or text of the server.
func classify(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return deadlineFailure() // the same result as a deadline that the socket saw first
	}

	if ctx.Err() != nil {
		return fmt.Errorf("redis read: %w", storekit.EndedFailure(ctx))
	}

	// The socket deadline of the client is the deadline of the context, and it can fire before the context itself
	// reports the end: a deadline that has passed is the same failure, whichever of the two is seen first.
	//nolint:forbidigo // compares against Go runtime clock used by ctx.Deadline
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return deadlineFailure()
	}

	fetch, own := errors.AsType[*objectstore.FetchError](err)
	if own {
		return fetch // a failure of the store itself, with a cause of its own
	}

	reply, replied := errors.AsType[redis.Error](err)
	if replied {
		return replyClass(reply.Error())
	}

	if errors.Is(dialkit.DialClass(err, ErrUnavailable), dialkit.ErrCertificate) {
		return &objectstore.FetchError{Err: dialkit.ErrCertificate, Reason: objectstore.ReasonDenied}
	}

	netErr, isNet := errors.AsType[net.Error](err)
	if isNet && netErr.Timeout() || errors.Is(err, context.DeadlineExceeded) {
		return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonTimeout, Retryable: true}
	}

	return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
}

// replyClass is the result for an error that is an answer of the server: a refusal, a server that is still loading, or
// any other error of the server.
func replyClass(text string) error {
	switch {
	case refused(text):
		return &objectstore.FetchError{Err: ErrAuth, Reason: objectstore.ReasonDenied}
	case isLoading(text):
		return &objectstore.FetchError{Err: ErrLoading, Reason: objectstore.ReasonLoading, Retryable: true}
	}

	return &objectstore.FetchError{Err: ErrServer, Reason: objectstore.ReasonError, Retryable: true}
}

// classifyClose is the cause of a client that did not close: the text of the error is dropped.
func classifyClose(error) error { return ErrUnavailable }

// deadlineFailure is the result of a request that ran into its deadline: a timeout, whichever of the socket and the
// context reported it first.
func deadlineFailure() error {
	return &objectstore.FetchError{Err: context.DeadlineExceeded, Reason: objectstore.ReasonTimeout, Retryable: true}
}
