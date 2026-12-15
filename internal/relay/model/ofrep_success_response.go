package model

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// OFREPEvaluateSuccessResponse is the OFREP evaluation result (also the bulk result items, whose strong ETag hashes
// the serialized bytes).
//
//nolint:govet // fieldalignment: field order is the serialized key order, which the bulk ETag depends on
type OFREPEvaluateSuccessResponse struct {
	Key      string         `json:"key"`
	Value    any            `json:"value,omitzero"`
	Reason   string         `json:"reason"`
	Variant  string         `json:"variant"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// OFREPEvaluateRelayResponse is the OFREP evaluation result of a flag that has no metadata of its own, when the answer
// has keys of the relay to add: they are the fields of a [RelayMetadata], so no map is built. It writes the same bytes
// as an [OFREPEvaluateSuccessResponse] whose metadata is the map of the same keys. It is a type of its own, not an
// interface member of the other, because the encoder copies a value that it finds in an interface into a new one,
// which costs an allocation for every answer.
//
//nolint:govet // fieldalignment: field order is the serialized key order
type OFREPEvaluateRelayResponse struct {
	Key      string         `json:"key"`
	Value    any            `json:"value,omitzero"`
	Reason   string         `json:"reason"`
	Variant  string         `json:"variant"`
	Metadata *RelayMetadata `json:"metadata,omitempty"`
}

// MarshalJSONTo is the streaming method of [OFREPEvaluateSuccessResponse.MarshalJSONTo], for a result of this type.
func (r *OFREPEvaluateRelayResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, ok := r.Value.(flagstate.EncodedValue)
	if !ok || !stored.Held() {
		return errors.ErrUnsupported
	}

	var metadata any
	if r.Metadata != nil && !r.Metadata.Empty() {
		metadata = r.Metadata
	}

	return writeResult(enc, r.Key, r.Reason, r.Variant, metadata, stored, nil)
}

// MarshalJSONTo is the streaming method that encoding/json calls (in the Go versions that build it on
// encoding/json/v2). A result whose value is a stored encoding is written from a struct that holds the bytes as raw
// JSON: an interface that holds a value of a type with a method of its own costs the encoder two allocations, the raw
// field none. Any other result is left to the default encoding (the method reports it unsupported before it writes
// anything), so what it writes and what it allocates are what they were.
func (r *OFREPEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, ok := r.Value.(flagstate.EncodedValue)
	if !ok || !stored.Held() {
		return errors.ErrUnsupported
	}

	var metadata any
	if len(r.Metadata) > 0 {
		metadata = r.Metadata
	}

	return writeResult(enc, r.Key, r.Reason, r.Variant, metadata, stored, nil)
}

// writeResult writes an evaluation result in the key order of [OFREPEvaluateSuccessResponse] with the stored value,
// then the error fields of a bulk item when there are some. A nil metadata is not written.
func writeResult(
	enc *jsontext.Encoder, key, reason, variant string, metadata any, stored flagstate.EncodedValue,
	bulk *OFREPFlagBulkEvaluateSuccessResponse,
) error {
	w := flagstate.NewObjectWriter(enc)
	w.Key("key")
	w.String(key)

	// both callers pass a held value: the default encoding handles every other result
	w.Key("value")
	w.Raw(stored.Raw())

	w.Key("reason")
	w.String(reason)
	w.Key("variant")
	w.String(variant)

	if metadata != nil {
		w.Key("metadata")
		w.Any(metadata)
	}

	if bulk != nil {
		if bulk.ErrorCode != "" {
			w.Key("errorCode")
			w.String(bulk.ErrorCode)
		}

		if bulk.ErrorDetails != "" {
			w.Key("errorDetails")
			w.String(bulk.ErrorDetails)
		}
	}

	err := w.End()
	if err != nil {
		return fmt.Errorf("encoding an evaluation result: %w", err)
	}

	return nil
}

const (
	ofrepItemBaseBytes      = 36
	ofrepValueKeyOverhead   = 9
	ofrepRelayMetaBaseBytes = 14
	ofrepRuleNameOverhead   = 23
	ofrepLegacyCacheBytes   = 30
	ofrepCacheBytes         = 27
	ofrepDefaultRuleBytes   = 30
	ofrepSegmentStatusBytes = 43
	ofrepErrorCodeOverhead  = 15
	ofrepErrorDetOverhead   = 18
)

type ofrepErrorFields struct {
	code    string
	details string
}

// MarshalWireLine encodes the single-flag relay response into a newline-terminated JSON buffer matching [jsonkit.Wire].
func (r *OFREPEvaluateRelayResponse) MarshalWireLine() ([]byte, error) {
	line := RelayLine{Key: r.Key, Value: r.Value, Reason: r.Reason, Variant: r.Variant}
	if r.Metadata != nil {
		line.Metadata = *r.Metadata
	}

	return line.MarshalWireLine()
}

// RelayLine is [OFREPEvaluateRelayResponse] with its metadata held by value: nothing in it points to a block of its
// own, so a caller can keep the whole answer on its stack (a pointer to the metadata would make the metadata escape
// with the value of the answer, the escape analysis does not tell the fields of a struct apart).
type RelayLine struct {
	Value    any
	Key      string
	Reason   string
	Variant  string
	Metadata RelayMetadata
}

// MarshalWireLine encodes the answer, with its metadata when it is not empty, into a newline-terminated JSON buffer
// matching [jsonkit.Wire].
func (l *RelayLine) MarshalWireLine() ([]byte, error) {
	var relay *RelayMetadata
	if !l.Metadata.Empty() {
		relay = &l.Metadata
	}

	size := estimateOFREPItemBytes(l.Key, l.Value, l.Reason, l.Variant, 0, relay, ofrepErrorFields{}) + 1
	dst := make([]byte, 0, size)

	dst, err := appendOFREPItem(dst, l.Key, l.Value, l.Reason, l.Variant, nil, relay, ofrepErrorFields{})
	if err != nil {
		return nil, fmt.Errorf("encoding an evaluation result: %w", err)
	}

	return append(dst, '\n'), nil
}

// MarshalWireLine encodes the single-flag response into a newline-terminated JSON buffer matching [jsonkit.Wire].
func (r *OFREPEvaluateSuccessResponse) MarshalWireLine() ([]byte, error) {
	size := estimateOFREPItemBytes(
		r.Key, r.Value, r.Reason, r.Variant, jsonkit.EstimateMapBytes(r.Metadata), nil, ofrepErrorFields{},
	) + 1
	dst := make([]byte, 0, size)

	dst, err := appendOFREPItem(dst, r.Key, r.Value, r.Reason, r.Variant, r.Metadata, nil, ofrepErrorFields{})
	if err != nil {
		return nil, fmt.Errorf("encoding an evaluation result: %w", err)
	}

	return append(dst, '\n'), nil
}

func estimateOFREPItemBytes(
	key string,
	value any,
	reason, variant string,
	metaBytes int,
	metaRelay *RelayMetadata,
	errFields ofrepErrorFields,
) int {
	size := ofrepItemBaseBytes + len(key) + len(reason) + len(variant) + metaBytes

	if value != nil {
		if enc, ok := value.(flagstate.EncodedValue); ok {
			if enc.Held() {
				size += ofrepValueKeyOverhead + enc.Len()
			}
		} else {
			size += ofrepValueKeyOverhead + jsonkit.EstimateValueBytes(value)
		}
	}

	size += estimateRelayMetadataBytes(metaRelay)

	if errFields.code != "" {
		size += ofrepErrorCodeOverhead + len(errFields.code)
	}

	if errFields.details != "" {
		size += ofrepErrorDetOverhead + len(errFields.details)
	}

	return size
}

func estimateRelayMetadataBytes(metaRelay *RelayMetadata) int {
	if metaRelay == nil {
		return 0
	}

	size := ofrepRelayMetaBaseBytes
	if metaRelay.EvaluatedRuleName != "" {
		size += ofrepRuleNameOverhead + len(metaRelay.EvaluatedRuleName)
	}

	if metaRelay.LegacyCacheable {
		size += ofrepLegacyCacheBytes
	}

	if metaRelay.Cacheable {
		size += ofrepCacheBytes
	}

	if metaRelay.DefaultRule {
		size += ofrepDefaultRuleBytes
	}

	if metaRelay.SegmentStatus != SegmentStatusNone {
		size += ofrepSegmentStatusBytes
	}

	return size
}

func appendOFREPItem(
	dst []byte,
	key string,
	value any,
	reason, variant string,
	metaMap map[string]any,
	metaRelay *RelayMetadata,
	errFields ofrepErrorFields,
) ([]byte, error) {
	var err error

	dst = append(dst, `{"key":`...)
	dst = jsonkit.AppendString(dst, key)

	dst, err = appendOFREPItemValue(dst, value)
	if err != nil {
		return nil, err
	}

	dst = append(dst, `,"reason":`...)
	dst = jsonkit.AppendString(dst, reason)
	dst = append(dst, `,"variant":`...)
	dst = jsonkit.AppendString(dst, variant)

	dst, err = appendOFREPItemMeta(dst, metaMap, metaRelay)
	if err != nil {
		return nil, err
	}

	if errFields.code != "" {
		dst = append(dst, `,"errorCode":`...)
		dst = jsonkit.AppendString(dst, errFields.code)
	}

	if errFields.details != "" {
		dst = append(dst, `,"errorDetails":`...)
		dst = jsonkit.AppendString(dst, errFields.details)
	}

	return append(dst, '}'), nil
}

func appendOFREPItemValue(dst []byte, value any) ([]byte, error) {
	if value == nil {
		return dst, nil
	}

	if stored, ok := value.(flagstate.EncodedValue); ok {
		if !stored.Held() {
			return nil, fmt.Errorf("appending value: %w", flagstate.ErrNoEncoding)
		}

		dst = append(dst, `,"value":`...)

		return append(dst, stored.Raw()...), nil
	}

	dst = append(dst, `,"value":`...)

	var err error

	dst, err = jsonkit.AppendValue(dst, value)
	if err != nil {
		return nil, fmt.Errorf("appending value: %w", err)
	}

	return dst, nil
}

func appendOFREPItemMeta(dst []byte, metaMap map[string]any, metaRelay *RelayMetadata) ([]byte, error) {
	var err error

	if metaRelay != nil {
		dst = append(dst, `,"metadata":`...)

		dst, err = appendRelayMetadata(dst, metaRelay)
		if err != nil {
			return nil, fmt.Errorf("appending relay metadata: %w", err)
		}

		return dst, nil
	}

	if len(metaMap) > 0 {
		dst = append(dst, `,"metadata":`...)

		dst, err = jsonkit.AppendMap(dst, metaMap)
		if err != nil {
			return nil, fmt.Errorf("appending metadata map: %w", err)
		}
	}

	return dst, nil
}
