package postgresstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

// The SQLSTATE codes (see the PostgreSQL error codes) that the store tells apart.
const (
	stateInsufficientPrivilege = "42501"
	stateUndefinedTable        = "42P01"
	stateInvalidSchema         = "3F000"
	stateUndefinedColumn       = "42703"
	// classAuthorization is the class of the codes of a refused login: invalid_authorization_specification (28000)
	// and invalid_password (28P01).
	classAuthorization = "28"
)

// classify maps the error of a query to the results of [objectstore.ObjectStore]. A context that has ended is its own
// cause, so that the reader tells a cancellation and a deadline from a failure of the database. A refused login or a
// missing privilege does not pass by a retry. A table or schema that is not there is [objectstore.ErrNotFound]. A timer
// of the network that ends is the deadline. Everything else may pass by itself. No result holds the error of the
// driver: it names the host and the user of the URI.
func classify(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%w", storekit.EndedFailure(ctx))
	}

	if state, isServer := serverState(err); isServer {
		switch {
		case state == stateInsufficientPrivilege || strings.HasPrefix(state, classAuthorization):
			return &objectstore.FetchError{Err: ErrAccessRefused, Reason: objectstore.ReasonDenied}
		case state == stateUndefinedTable || state == stateInvalidSchema:
			return objectstore.ErrNotFound
		case state == stateUndefinedColumn:
			return &objectstore.FetchError{Err: ErrColumn, Reason: objectstore.ReasonError, Retryable: true}
		}
	}

	if timedOut(err) {
		return &objectstore.FetchError{Err: context.DeadlineExceeded, Reason: objectstore.ReasonError, Retryable: true}
	}

	return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
}

// timedOut tells a timer that ended: one of the network, or a deadline.
func timedOut(err error) bool {
	netErr, isNet := errors.AsType[net.Error](err)

	return isNet && netErr.Timeout() || errors.Is(err, context.DeadlineExceeded)
}

// serverState is the SQLSTATE of an error that the server sent.
func serverState(err error) (string, bool) {
	pgErr, isServer := errors.AsType[*pgconn.PgError](err)
	if !isServer {
		return "", false
	}

	return pgErr.Code, true
}
