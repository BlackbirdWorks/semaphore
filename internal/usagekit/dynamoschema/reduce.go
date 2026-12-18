package dynamoschema

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// coder is what an error of the AWS SDK that carries an answer of the service offers (the smithy API error has this
// method too): the package matches it by method, so that it imports nothing of the SDK.
type coder interface {
	error
	ErrorCode() string
}

// codeRE bounds what is reported of an error code: a short token, as the service names them. Anything else is not
// reported.
var codeRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.]{0,63}$`)

// ErrorCode is the error code of the answer of the service in the error; false when the error is no answer of the
// service (no route, a refused connection, the end of a context).
func ErrorCode(err error) (string, bool) {
	api, ok := errors.AsType[coder](err)
	if !ok {
		return "", false
	}

	return api.ErrorCode(), true
}

// Reduce reduces the error of a call to a class that holds no address, table, key, credential or flag text: the end
// of the context passes through, an answer of the service is [store.ErrReplied] with its error code (an answer whose
// code is no short token is [store.ErrUnexpectedReply]), and every other failure (no route, a refused or broken
// connection, credentials that cannot be fetched) is [store.ErrUnavailable]. The message of an SDK error quotes the
// endpoint, the request and sometimes the table: it is dropped.
func Reduce(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	code, replied := ErrorCode(err)
	if !replied {
		return store.ErrUnavailable
	}

	if !codeRE.MatchString(code) {
		return store.ErrUnexpectedReply
	}

	return fmt.Errorf("reply of the store: %w", store.Replied(code))
}
