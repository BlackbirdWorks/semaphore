package mongoexporter

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// maxCode bounds the error code of the server that is reported: the codes are small positive numbers.
const maxCode = 1_000_000

func isServerSelection(err error) bool {
	_, ok := errors.AsType[topology.ServerSelectionError](err)

	return ok
}

// errorClass reduces the error of a call to a class that holds no address, user, database, collection or key: the end
// of the context passes through (a failure to select a server is [store.ErrUnavailable]), an answer of the server is
// [store.ErrReplied] with its numeric error code in decimal
// (the code of the first write error of a bulk write, or the code of its write concern error), and every other failure
// is [store.ErrUnavailable]. The text of the driver error quotes the address and sometimes the document: it is dropped.
func errorClass(err error) error {
	switch {
	case errors.Is(err, ErrUnacknowledged):
		return ErrUnacknowledged
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case isServerSelection(err):
		// the driver gives up on finding a server when its selection timeout or the context ends: either way the
		// server is not reachable, which is not the end of the caller's own context
		return store.ErrUnavailable
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	if refused, ok := errors.AsType[refusedAllError](err); ok {
		return fmt.Errorf("%w", store.Replied(strconv.Itoa(refused.code)))
	}

	server, replied := errors.AsType[mongo.ServerError](err)
	if !replied {
		return store.ErrUnavailable
	}

	codes := server.ErrorCodes()
	if len(codes) == 0 || codes[0] <= 0 || codes[0] > maxCode {
		return store.ErrUnexpectedReply
	}

	return fmt.Errorf("%w", store.Replied(strconv.Itoa(codes[0])))
}
