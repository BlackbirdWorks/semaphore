package model

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// OFREPEvaluateResponseError is the error response of an OFREP flag evaluation.
type OFREPEvaluateResponseError struct {
	OFREPCommonResponseError `yaml:",inline"`

	Key string `json:"key"`
}

// OFREPNotFoundResponseError is the 404 response of an OFREP flag evaluation (the flag does not exist): no reason.
type OFREPNotFoundResponseError struct {
	ErrorCode    flagdef.ErrorCode `enum:"FLAG_NOT_FOUND" json:"errorCode"`
	ErrorDetails string            `json:"errorDetails"`
	Key          string            `json:"key"`
}

// OFREPCommonResponseError is the error response shared by the OFREP endpoints.
type OFREPCommonResponseError struct {
	ErrorCode    flagdef.ErrorCode `enum:"PROVIDER_NOT_READY,FLAG_NOT_FOUND,PARSE_ERROR,TYPE_MISMATCH,GENERAL,INVALID_CONTEXT,TARGETING_KEY_MISSING,FLAG_CONFIG" json:"errorCode"` //nolint:lll // struct tags can not be wrapped
	ErrorDetails string            `json:"errorDetails"`
	// Reason is ERROR in a 400 body (the .NET OFREP provider copies it from the error body).
	Reason string `enum:"ERROR" json:"reason,omitempty"`
}

func (o *OFREPCommonResponseError) Error() string {
	return fmt.Sprintf("[%s] %s", o.ErrorCode, o.ErrorDetails)
}
