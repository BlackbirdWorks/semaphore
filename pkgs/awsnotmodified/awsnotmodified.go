package awsnotmodified

import (
	"errors"
	"net/http"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
)

// Is reports whether err is the error the SDK returns for a conditional request answered with
// 304: an HTTP 304 in the response error, or the NotModified API error code. A caller checks it before any
// logging or counting, so a 304 is never handled as a failure.
func Is(err error) bool {
	if err == nil {
		return false
	}

	respErr, found := errors.AsType[*awshttp.ResponseError](err)
	if found && respErr.HTTPStatusCode() == http.StatusNotModified {
		return true
	}

	apiErr, ok := errors.AsType[smithy.APIError](err)

	return ok && apiErr.ErrorCode() == "NotModified"
}
