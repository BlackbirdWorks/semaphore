// Package pgerr reads the errors of the PostgreSQL driver without handing a driver type to the caller, so that a
// package that must stay free of the driver (a shared reduction of errors to classes) can still read an answer of the
// server.
package pgerr

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// Code is the SQLSTATE of an answer of the server in the error, and whether the error carries such an answer. The
// code is as the server sent it: it is not checked.
func Code(err error) (string, bool) {
	server, replied := errors.AsType[*pgconn.PgError](err)
	if !replied {
		return "", false
	}

	return server.Code, true
}
