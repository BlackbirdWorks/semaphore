package dynamodbexporter

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// The error codes of DynamoDB that the exporter tells apart.
const (
	// codeConditionFailed is the answer to the update of a last use that is older than the stored one: the expected
	// case of the "never moves back" rule, not an error.
	codeConditionFailed = "ConditionalCheckFailedException"
	// codeNoTable is the answer to a write into a table that does not exist.
	codeNoTable = "ResourceNotFoundException"
	// codeValidation is the answer to ONE item that cannot be stored: a key over its size limit, an item over 400 KB,
	// a number that would overflow. A repeat changes nothing.
	codeValidation = "ValidationException"
	// codeCollectionFull is the answer to ONE item whose item collection is over its size limit (a table with a local
	// secondary index; this table has none, so it is a defensive class). A repeat changes nothing.
	codeCollectionFull = "ItemCollectionSizeLimitExceededException"
)

// codeRE bounds what is reported of an error code: a short token, as the service names them. Anything else is not
// reported.
var codeRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.]{0,63}$`)

// codeOf is the error code of the answer of the service in the error, empty when the error is no answer of the
// service or its code is no short token.
func codeOf(err error) (string, bool) {
	api, ok := errors.AsType[smithy.APIError](err)
	if !ok {
		return "", false
	}

	return api.ErrorCode(), true
}

// errorClass reduces the error of a call to a class that holds no address, table, key, credential or flag text: the
// end of the context passes through, an answer of the service is [store.ErrReplied] with its error code (an answer
// whose code is no short token is [store.ErrUnexpectedReply]), and every other failure (no route, a refused or broken
// connection, credentials that cannot be fetched) is [store.ErrUnavailable]. The message of an SDK error quotes the
// endpoint, the request and sometimes the table: it is dropped.
func errorClass(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	code, replied := codeOf(err)
	if !replied {
		return store.ErrUnavailable
	}

	if !codeRE.MatchString(code) {
		return store.ErrUnexpectedReply
	}

	return fmt.Errorf("%w", store.Replied(code))
}
