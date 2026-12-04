package mongostore

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/auth"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// The error codes of the server that mean the credentials or the permission are refused (see the MongoDB error
// codes): UserNotFound, Unauthorized, AuthenticationFailed, RoleNotFound and AuthorizationFailed in a mongos.
const (
	codeUserNotFound  = 11
	codeUnauthorized  = 13
	codeAuthFailed    = 18
	codeRoleNotFound  = 31
	codeAtlasAuthFail = 8000
)

// classify maps the error of a command to the results of [objectstore.ObjectStore]. A context that has ended is its own
// cause, so that the reader tells a cancellation and a deadline from a failure of the database. A refused
// credential or permission does not pass by a retry. A timer of the driver that ends is the deadline. Everything else
// may pass by itself. No result holds the error of
// the driver: it names the hosts of the URI.
func classify(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%w", storekit.EndedFailure(ctx))
	}

	if refused(err) {
		return &objectstore.FetchError{Err: ErrAccessRefused, Reason: objectstore.ReasonDenied}
	}

	// the driver has its own timers (the selection of a server, the network): one of them can end the call a moment
	// before the deadline of the context does, and it is the same deadline for the reader
	if mongo.IsTimeout(err) {
		return &objectstore.FetchError{Err: context.DeadlineExceeded, Reason: objectstore.ReasonError, Retryable: true}
	}

	return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
}

// refused tells an error of authentication or authorisation.
func refused(err error) bool {
	if _, isAuth := errors.AsType[*auth.Error](err); isAuth {
		return true
	}

	command, isCommand := errors.AsType[mongo.CommandError](err)
	if !isCommand {
		return false
	}

	switch command.Code {
	case codeUserNotFound, codeUnauthorized, codeAuthFailed, codeRoleNotFound, codeAtlasAuthFail:
		return true
	}

	return false
}
