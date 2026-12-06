package postgresexporter

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// sqlstateUndefinedTable is the SQLSTATE of a statement on a table that does not exist.
const sqlstateUndefinedTable = "42P01"

// sqlstateLen is the length of a SQLSTATE.
const sqlstateLen = 5

// errorClass reduces the error of a call to a class that holds no address, user, table name or statement: the end of
// the context passes through, a missing table is [ErrMissingTables], any other answer of the server is
// [store.ErrReplied] followed by its SQLSTATE (an answer without a valid one is [store.ErrUnexpectedReply]), and
// every other failure, a refused or broken connection and a timeout of the driver included, is [store.ErrUnavailable].
func errorClass(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	server, replied := errors.AsType[*pgconn.PgError](err)
	if !replied {
		return store.ErrUnavailable
	}

	switch {
	case !validSQLState(server.Code):
		return store.ErrUnexpectedReply
	case server.Code == sqlstateUndefinedTable:
		return ErrMissingTables
	}

	return fmt.Errorf("%w %s", store.ErrReplied, server.Code)
}

// validSQLState reports whether code is five characters of 0-9 and A-Z, as the standard writes a SQLSTATE.
func validSQLState(code string) bool {
	if len(code) != sqlstateLen {
		return false
	}

	for i := range len(code) {
		c := code[i]
		if (c < '0' || c > '9') && (c < 'A' || c > 'Z') {
			return false
		}
	}

	return true
}
