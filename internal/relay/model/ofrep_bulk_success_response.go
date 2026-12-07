package model

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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
	InactivityDelaySec int    `json:"inactivityDelaySec,omitzero"`
}

// OFREPFlagBulkEvaluateSuccessResponse is the result of one flag in an OFREP bulk evaluation.
//
// It repeats the fields of [OFREPEvaluateSuccessResponse] instead of embedding it: encoding/json/v2 does not read a
// struct that embeds a type with marshal methods.
type OFREPFlagBulkEvaluateSuccessResponse struct {
	Key          string         `json:"key"`
	Value        any            `json:"value,omitzero"`
	Reason       string         `json:"reason"`
	Variant      string         `json:"variant"`
	Metadata     map[string]any `json:"metadata,omitempty"`
	ErrorCode    string         `json:"errorCode,omitempty"`
	ErrorDetails string         `json:"errorDetails,omitempty"`
}

// MarshalJSONTo writes the item, see [OFREPEvaluateSuccessResponse.MarshalJSONTo]. It is defined here too because the
// method of the embedded result would otherwise be promoted and drop the error fields. An item with no stored value
// is left to the default encoding of its fields.
func (r *OFREPFlagBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, ok := r.Value.(flagstate.EncodedValue)
	if !ok || !stored.Held() {
		return errors.ErrUnsupported
	}

	var metadata any
	if len(r.Metadata) > 0 {
		metadata = r.Metadata
	}

	return writeResult(enc, r.Key, r.Reason, r.Variant, metadata, stored, r)
}

const (
	bulkOuterOverhead        = 16
	bulkEventStreamsOverhead = 18
	bulkEventStreamItemBytes = 28
	bulkEventDelayBytes      = 28
	bulkDecimalBase          = 10
)

// MarshalWireLine encodes the bulk evaluation response into a single newline-terminated JSON buffer matching
// [jsonkit.Wire], writing directly into one pre-sized slice without reflection per item.
func (r *OFREPBulkEvaluateSuccessResponse) MarshalWireLine() ([]byte, error) {
	size := bulkOuterOverhead + len(r.Flags) + estimateBulkStreamsBytes(r.EventStreams)
	for i := range r.Flags {
		item := &r.Flags[i]
		size += estimateOFREPItemBytes(
			item.Key, item.Value, item.Reason, item.Variant,
			jsonkit.EstimateMapBytes(item.Metadata), nil, ofrepErrorFields{item.ErrorCode, item.ErrorDetails},
		)
	}

	dst := make([]byte, 0, size)

	var err error

	dst, err = appendBulkFlags(dst, r.Flags)
	if err != nil {
		return nil, err
	}

	if len(r.EventStreams) > 0 {
		dst = appendBulkStreams(dst, r.EventStreams)
	}

	return append(dst, "}\n"...), nil
}

func estimateBulkStreamsBytes(streams []OFREPEventStream) int {
	if len(streams) == 0 {
		return 0
	}

	size := bulkEventStreamsOverhead + len(streams)
	for i := range streams {
		size += bulkEventStreamItemBytes + len(streams[i].Type) + len(streams[i].URL)
		if streams[i].InactivityDelaySec != 0 {
			size += bulkEventDelayBytes
		}
	}

	return size
}

func appendBulkFlags(dst []byte, flags []OFREPFlagBulkEvaluateSuccessResponse) ([]byte, error) {
	if flags == nil {
		return append(dst, `{"flags":null`...), nil
	}

	dst = append(dst, `{"flags":[`...)

	var err error

	for i := range flags {
		if i > 0 {
			dst = append(dst, ',')
		}

		item := &flags[i]

		dst, err = appendOFREPItem(
			dst, item.Key, item.Value, item.Reason, item.Variant,
			item.Metadata, nil, ofrepErrorFields{item.ErrorCode, item.ErrorDetails},
		)
		if err != nil {
			return nil, fmt.Errorf("encoding bulk flag %q: %w", item.Key, err)
		}
	}

	return append(dst, ']'), nil
}

func appendBulkStreams(dst []byte, streams []OFREPEventStream) []byte {
	dst = append(dst, `,"eventStreams":[`...)

	for i := range streams {
		if i > 0 {
			dst = append(dst, ',')
		}

		stream := &streams[i]

		dst = append(dst, `{"type":`...)
		dst = jsonkit.AppendString(dst, stream.Type)
		dst = append(dst, `,"url":`...)
		dst = jsonkit.AppendString(dst, stream.URL)

		if stream.InactivityDelaySec != 0 {
			dst = append(dst, `,"inactivityDelaySec":`...)
			dst = strconv.AppendInt(dst, int64(stream.InactivityDelaySec), bulkDecimalBase)
		}

		dst = append(dst, '}')
	}

	return append(dst, ']')
}
