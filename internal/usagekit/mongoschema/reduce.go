package mongoschema

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/blackbirdworks/semaphore/pkgs/mongoerr"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// maxCode bounds the error code of the server that is reported: the codes are small positive numbers.
const maxCode = 1_000_000

// Reduce reduces the error of a call to a class that holds no address, user, database, collection or key: the end of
// the context passes through (a failure to select a server is [store.ErrUnavailable], also when the selection ended
// by its own timeout), an answer of the server is [store.ErrReplied] with its numeric error code in decimal (an answer
// without a sane code is [store.ErrUnexpectedReply]), and every other failure is [store.ErrUnavailable]. The text of
// the driver error quotes the address and sometimes the document: it is dropped.
func Reduce(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case mongoerr.IsServerSelection(err):
		return store.ErrUnavailable
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	codes, replied := mongoerr.ServerCodes(err)
	if !replied {
		return store.ErrUnavailable
	}

	if len(codes) == 0 {
		return store.ErrUnexpectedReply
	}

	return replyCode(codes[0])
}

// replyCode is the class of an answer of the server with that numeric code.
func replyCode(code int) error {
	if code <= 0 || code > maxCode {
		return store.ErrUnexpectedReply
	}

	return fmt.Errorf("reply of the store: %w", store.Replied(strconv.Itoa(code)))
}
