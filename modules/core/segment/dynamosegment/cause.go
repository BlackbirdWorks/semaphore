package dynamosegment

import (
	"context"
	"errors"
	"net"
	"syscall"

	"github.com/aws/smithy-go"
)

// Cause is the reason of a failed call to the DAX client, from a fixed vocabulary. It is the only part of the error
// that reaches the log: the text of an error can carry an endpoint, a host name or request data.
type Cause string

// The causes. A value that no error maps to is [CauseOther].
const (
	// CauseNotReady: the client of the cluster was still being built when the call ended.
	CauseNotReady Cause = "not-ready"
	// CauseNoRoute: the client has no route to a member of the cluster (a wrong endpoint, or a cluster that is silent).
	CauseNoRoute Cause = "no-route"
	// CauseUnknownHost: the host name of the endpoint does not resolve.
	CauseUnknownHost Cause = "unknown-host"
	// CauseConnectionRefused: the host answered that nothing listens on the port.
	CauseConnectionRefused Cause = "connection-refused"
	// CauseConnectionReset: the cluster closed the connection.
	CauseConnectionReset Cause = "connection-reset"
	// CauseNetwork: another failure of the network.
	CauseNetwork Cause = "network"
	// CauseTimeout: the call or the cluster took too long.
	CauseTimeout Cause = "timeout"
	// CauseCanceled: the call was canceled.
	CauseCanceled Cause = "canceled"
	// CauseAccessDenied: the caller has no permission (for example the dax: action).
	CauseAccessDenied Cause = "access-denied"
	// CauseBadCredentials: the credentials were refused or expired.
	CauseBadCredentials Cause = "bad-credentials"
	// CauseTableNotFound: the cluster reports that the table does not exist.
	CauseTableNotFound Cause = "table-not-found"
	// CauseThrottled: the cluster or the table asked to slow down.
	CauseThrottled Cause = "throttled"
	// CauseServerError: the cluster answered with a server error.
	CauseServerError Cause = "server-error"
	// CauseInvalidRequest: the cluster refused the request as invalid.
	CauseInvalidRequest Cause = "invalid-request"
	// CauseAPIError: another error that the service answered with.
	CauseAPIError Cause = "api-error"
	// CauseOther: nothing above applies.
	CauseOther Cause = "other"
)

// notReady is what the error of a client that is still being built says of itself.
type notReady interface {
	error
	NotReady() bool
}

// causeOf maps the error of a call to its [Cause].
func causeOf(err error) Cause {
	pending, building := errors.AsType[notReady](err)
	if building && pending.NotReady() {
		return CauseNotReady
	}

	if _, unreachable := errors.AsType[*unreachableError](err); unreachable {
		return CauseNetwork // the DAX client names a closed connection "Unknown": no answer of the cluster
	}

	if api, ok := errors.AsType[smithy.APIError](err); ok {
		return causeOfCode(api.ErrorCode())
	}

	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return CauseUnknownHost
	}

	cause, found := causeOfNetwork(err)
	if found {
		return cause
	}

	if _, ok := errors.AsType[*smithy.OperationError](err); ok {
		return CauseNoRoute // the client of the library finds no route: the operation error holds no service error
	}

	return CauseOther
}

// causeOfNetwork maps the errors of the connection and of the contexts.
func causeOfNetwork(err error) (Cause, bool) {
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return CauseConnectionRefused, true
	case errors.Is(err, syscall.ECONNRESET):
		return CauseConnectionReset, true
	case errors.Is(err, context.DeadlineExceeded):
		return CauseTimeout, true
	case errors.Is(err, context.Canceled):
		return CauseCanceled, true
	}

	if netErr, ok := errors.AsType[net.Error](err); ok {
		if netErr.Timeout() {
			return CauseTimeout, true
		}

		return CauseNetwork, true
	}

	return CauseOther, false
}

// causeOfCode maps the error code of a service answer.
func causeOfCode(code string) Cause {
	switch code {
	case "AccessDeniedException", "AccessDenied", "UnauthorizedOperation":
		return CauseAccessDenied
	case "UnrecognizedClientException", "InvalidSignatureException", "ExpiredTokenException", "InvalidClientTokenId",
		"IncompleteSignature", "MissingAuthenticationToken":
		return CauseBadCredentials
	case "ResourceNotFoundException":
		return CauseTableNotFound
	case "InternalServerError", "ServiceUnavailable":
		return CauseServerError
	case "ValidationException", "InvalidParameter":
		return CauseInvalidRequest
	case "ResponseTimeout", "RequestTimeout":
		return CauseTimeout
	}

	if throttled(code) {
		return CauseThrottled
	}

	return CauseAPIError
}
