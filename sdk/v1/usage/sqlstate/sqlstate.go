// Package sqlstate reduces the error of a PostgreSQL call to a class of package store that holds no address, user,
// table name or statement. The usage exporter and the usage adapter for PostgreSQL share it, so a failure of the write
// side and one of the read side read alike. It carries no compatibility promise: import package store for the
// classes, not this package.
package sqlstate

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// undefinedTable is the SQLSTATE of a statement on a table that does not exist.
const undefinedTable = "42P01"

// codeLen is the length of a SQLSTATE.
const codeLen = 5

// Reduce reduces the error of a call: the end of the context passes through, any answer of the server is
// [store.ErrReplied] followed by its SQLSTATE (an answer without a valid one is [store.ErrUnexpectedReply]), and every
// other failure, a refused or broken connection and a timeout of the driver included, is [store.ErrUnavailable].
func Reduce(err error) error {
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

	if !validCode(server.Code) {
		return store.ErrUnexpectedReply
	}

	return &replycode.Error{Code: server.Code, Name: "sqlstate"}
}

// IsUndefinedTable reports whether the error is the answer of the server for a table that does not exist.
func IsUndefinedTable(err error) bool {
	server, replied := errors.AsType[*pgconn.PgError](err)

	return replied && server.Code == undefinedTable
}

// validCode reports whether code is five characters of 0-9 and A-Z, as the standard writes a SQLSTATE.
func validCode(code string) bool {
	if len(code) != codeLen {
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
