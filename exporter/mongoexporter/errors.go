package mongoexporter

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// maxCode bounds the error code of the server that is reported: the codes are small positive numbers.
const maxCode = 1_000_000

// errorClass reduces the error of a call to a class that holds no address, user, database, collection or key: the end
// of the context passes through, an answer of the server is [store.ErrReplied] with its numeric error code in decimal
// (the code of the first write error of a bulk write, or the code of its write concern error), and every other failure
// is [store.ErrUnavailable]. The text of the driver error quotes the address and sometimes the document: it is dropped.
func errorClass(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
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
