package ofrep

import (
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// NewEvaluateError returns the 400 OFREP error response for a failed flag evaluation: it has the reason ERROR.
func NewEvaluateError(
	key string,
	errorCode flagdef.ErrorCode,
	errorDetails string,
) *model.OFREPEvaluateResponseError {
	return &model.OFREPEvaluateResponseError{
		ErrorCode:    errorCode,
		ErrorDetails: errorDetails,
		Reason:       flagdef.ReasonError,
		Key:          key,
	}
}

// NewNotFoundError returns the 404 OFREP error response for a flag that does not exist: it has no reason.
func NewNotFoundError(key, errorDetails string) *model.OFREPEvaluateResponseError {
	return &model.OFREPEvaluateResponseError{
		ErrorCode:    flagdef.ErrorCodeFlagNotFound,
		ErrorDetails: errorDetails,
		Reason:       "",
		Key:          key,
	}
}

// NewOFREPCommonError returns the 400 OFREP error response shared by the OFREP endpoints: it has the reason ERROR.
func NewOFREPCommonError(
	errorCode flagdef.ErrorCode,
	errorDetails string,
) *model.OFREPCommonResponseError {
	return &model.OFREPCommonResponseError{
		ErrorCode:    errorCode,
		ErrorDetails: errorDetails,
		Reason:       flagdef.ReasonError,
	}
}
