package postgresexporter

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/usagekit/sqlstate"
)

// errorClass reduces the error of a call to a class that holds no address, user, table name or statement: a missing
// table is [ErrMissingTables], any other error is reduced by [sqlstate.Reduce] (the end of the context passes through,
// an answer of the server is [store.ErrReplied] with its SQLSTATE, every other failure is [store.ErrUnavailable]).
func errorClass(err error) error {
	if sqlstate.IsUndefinedTable(err) {
		return ErrMissingTables
	}

	return fmt.Errorf("postgres call: %w", sqlstate.Reduce(err))
}
