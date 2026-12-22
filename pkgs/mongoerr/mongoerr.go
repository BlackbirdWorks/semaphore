// Package mongoerr reads the errors of the MongoDB driver without handing a driver type to the caller, so that a
// package that must stay free of the driver (a shared schema, a client of the usage SDK) can still tell the classes
// of failure apart.
package mongoerr

import (
	"errors"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
)

// ServerCodes are the numeric error codes of an answer of the server in the error (the first is the one that counts),
// and whether the error carries an answer of the server at all. The slice is empty for an answer without a code.
func ServerCodes(err error) ([]int, bool) {
	server, replied := errors.AsType[mongo.ServerError](err)
	if !replied {
		return nil, false
	}

	return server.ErrorCodes(), true
}

// IsServerSelection reports whether the error is a failure to select a server (no server was reachable in time).
func IsServerSelection(err error) bool {
	_, ok := errors.AsType[topology.ServerSelectionError](err)

	return ok
}
