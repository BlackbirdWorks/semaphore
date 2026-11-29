package model

import (
	"encoding/json/jsontext"
	"errors"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

// OFREPBulkEvaluateSuccessResponse is the response body of a successful OFREP bulk evaluation.
type OFREPBulkEvaluateSuccessResponse struct {
	Flags        []OFREPFlagBulkEvaluateSuccessResponse `json:"flags"`
	EventStreams []OFREPEventStream                     `json:"eventStreams,omitempty"`
}

// OFREPEventStream describes a stream a provider can subscribe to in order to be notified
// of flag changes instead of polling, as defined by OpenFeature ADR-0008.
type OFREPEventStream struct {
	Type               string `json:"type"`
	URL                string `json:"url"`
	InactivityDelaySec int    `json:"inactivityDelaySec,omitempty"`
}

// OFREPFlagBulkEvaluateSuccessResponse is the result of one flag in an OFREP bulk evaluation.
type OFREPFlagBulkEvaluateSuccessResponse struct {
	OFREPEvaluateSuccessResponse

	ErrorCode    string `json:"errorCode,omitempty"`
	ErrorDetails string `json:"errorDetails,omitempty"`
}

// MarshalJSONTo is the streaming method of the item: see [OFREPEvaluateSuccessResponse.MarshalJSONTo]. It is defined
// here too because the method of the embedded result would otherwise be promoted and drop the error fields.
func (r *OFREPFlagBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, ok := r.Value.(flagstate.EncodedValue)
	if !ok || !stored.Held() {
		return errors.ErrUnsupported
	}

	return writeResult(enc, &r.OFREPEvaluateSuccessResponse, stored, r)
}
