package dynamostore

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// The causes of a failed read. None of them holds an endpoint, a table, an account, a role or a request id: the text of
// the SDK error has them and is dropped; only the short error code of the service is kept.
var (
	// ErrAccessRefused is the cause of an answer that refuses the credentials or the permission.
	ErrAccessRefused = errors.New("objectstore: DynamoDB access refused")
	// ErrRequestRefused is the cause of any other answer that refuses the request (a name or a setting is wrong).
	ErrRequestRefused = errors.New("objectstore: DynamoDB refused the request")
	// ErrThrottled is the cause of an answer that throttles the request.
	ErrThrottled = errors.New("objectstore: DynamoDB throttled the request")
	// ErrUnavailable is the cause of every other failure: no answer, a lost connection, a server error.
	ErrUnavailable = errors.New("objectstore: DynamoDB is not available")
)

// maxCodeLength bounds the error code that is kept in a cause.
const maxCodeLength = 64

// classify maps the error of a call to the results of [objectstore.ObjectStore]. A context that has ended is its own
// cause, so that the reader tells a cancellation and a deadline from a failure of the service. A missing table is
// [objectstore.ErrNotFound]. A refused credential, permission or request does not pass by a retry; a throttle and a
// server error may.
func classify(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("classify read: %w", storekit.EndedFailure(ctx))
	}

	if _, missing := errors.AsType[*types.ResourceNotFoundException](err); missing {
		return objectstore.ErrNotFound
	}

	code := ""
	if apiErr, isAPI := errors.AsType[smithy.APIError](err); isAPI {
		code = apiErr.ErrorCode()
	}

	status := 0
	if respErr, found := errors.AsType[*awshttp.ResponseError](err); found {
		status = respErr.HTTPStatusCode()
	}

	switch {
	case throttleCode(code), status == http.StatusTooManyRequests:
		return &objectstore.FetchError{
			Err: withCode(ErrThrottled, code), Reason: objectstore.ReasonError, Retryable: true, Throttled: true,
		}
	case refusedCode(code), status == http.StatusUnauthorized, status == http.StatusForbidden:
		return &objectstore.FetchError{Err: withCode(ErrAccessRefused, code), Reason: objectstore.ReasonDenied}
	case status >= http.StatusInternalServerError:
		return &objectstore.FetchError{
			Err: withCode(ErrUnavailable, code), Reason: objectstore.ReasonError, Retryable: true,
		}
	case status >= http.StatusBadRequest:
		return &objectstore.FetchError{Err: withCode(ErrRequestRefused, code), Reason: objectstore.ReasonDenied}
	}

	// no answer of the service: a transport error, credentials that cannot be loaded, an exhausted retry quota
	return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
}

// throttleCode tells the error codes of DynamoDB that throttle a request.
func throttleCode(code string) bool {
	switch code {
	case "ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded",
		"ThrottledException", "TooManyRequestsException":
		return true
	}

	return false
}

// refusedCode tells the error codes that refuse the credentials or the permission.
func refusedCode(code string) bool {
	switch code {
	case "AccessDeniedException", "UnrecognizedClientException", "InvalidSignatureException", "ExpiredTokenException",
		"MissingAuthenticationTokenException", "IncompleteSignatureException", "InvalidClientTokenId",
		"UnauthorizedException", "AccessDenied":
		return true
	}

	return false
}

// withCode adds the error code of the service to a cause when the code is a plain identifier.
func withCode(cause error, code string) error {
	if code == "" || len(code) > maxCodeLength {
		return cause
	}

	for _, char := range []byte(code) {
		if char < 'A' || char > 'z' || char > 'Z' && char < 'a' {
			return cause
		}
	}

	return fmt.Errorf("%w (%s)", cause, code)
}
