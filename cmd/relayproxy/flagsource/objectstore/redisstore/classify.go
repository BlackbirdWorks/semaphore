package redisstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/dialkit"
)

// The causes of a failed command. None holds text of the server or of the connection: an address, a user name or a
// refused value could be in it.
var (
	// ErrAuth is the cause of a server that refused the login (NOAUTH, WRONGPASS) or the command (NOPERM).
	ErrAuth = errors.New("redis: the server refused the credentials or the command")
	// ErrUnavailable is the cause of a server that could not be reached or ended the connection.
	ErrUnavailable = errors.New("redis: the server cannot be reached")
	// ErrServer is the cause of any other error of the server (LOADING, READONLY, CLUSTERDOWN, a busy script).
	ErrServer = errors.New("redis: the server answered with an error")
	// ErrNotJSON is the cause of a value under the prefix of a flag file that is not JSON.
	ErrNotJSON = errors.New("redis: a value of a flag file is not JSON")
)

// refusal are the first words of the errors of the server that a retry does not fix without a change of the setting or
// of the ACL of the user.
var refusal = []string{"NOAUTH", "WRONGPASS", "NOPERM"}

// isWrongType reports whether the server answered that the key holds no string.
func isWrongType(err error) bool {
	reply, ok := errors.AsType[redis.Error](err)

	return ok && strings.HasPrefix(reply.Error(), "WRONGTYPE")
}

// classify maps the error of a command to the results of [objectstore.ObjectStore]. No result holds an address, a user
// name or text of the server.
func classify(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%w", storekit.EndedFailure(ctx))
	}

	if fetch, ok := errors.AsType[*objectstore.FetchError](err); ok {
		return fetch // a failure of the store itself, with a cause of its own
	}

	if reply, ok := errors.AsType[redis.Error](err); ok {
		text := reply.Error()

		for _, word := range refusal {
			if strings.HasPrefix(text, word) {
				return &objectstore.FetchError{Err: ErrAuth, Reason: objectstore.ReasonDenied}
			}
		}

		return &objectstore.FetchError{Err: ErrServer, Reason: objectstore.ReasonError, Retryable: true}
	}

	if cause := dialkit.DialClass(err, ErrUnavailable); errors.Is(cause, dialkit.ErrCertificate) {
		return &objectstore.FetchError{Err: cause, Reason: objectstore.ReasonDenied}
	}

	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() || errors.Is(err, context.DeadlineExceeded) {
		return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonTimeout, Retryable: true}
	}

	return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
}

// classifyClose is the cause of a client that did not close: the text of the error is dropped.
func classifyClose(error) error { return ErrUnavailable }
