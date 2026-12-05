package model

import (
	"errors"
	"fmt"

	"github.com/danielgtaylor/huma/v2"
)

var errUnknownSegmentStatus = errors.New("unknown segment status")

// OFREPMetadata is the metadata of an OFREP evaluation result as it is sent: [RelayMetadata] for a flag that has no
// metadata of its own (the common case), [MapMetadata] for the metadata of a flag that has. The interface is sealed:
// only the two types of this package implement it, and the stock encoder writes the dynamic value.
//
// Both encode as one JSON object with the keys in ascending order, so a result has the same bytes whichever type it
// holds.
type OFREPMetadata interface {
	sealedOFREPMetadata()
	// Empty reports whether the metadata has no key, so the result leaves the "metadata" member out.
	Empty() bool
}

// RelayMetadata is the metadata of a result of a flag that has no metadata of its own: only the keys that the relay
// itself knows. The fields are declared in the ascending order of their JSON keys, the order in which a map of the same
// keys is written, and a field is left out exactly when the map would not hold the key.
type RelayMetadata struct {
	// EvaluatedRuleName is the name of the rule that gave the answer.
	EvaluatedRuleName string `json:"evaluatedRuleName,omitzero"`
	// LegacyCacheable is the legacy key "gofeatureflag_cacheable", sent with every cacheable answer.
	LegacyCacheable bool `json:"gofeatureflag_cacheable,omitzero"`
	// Cacheable is the key "semaphore_cacheable".
	Cacheable bool `json:"semaphore_cacheable,omitzero"`
	// SegmentStatus is the key "semaphore_segmentStatus": STALE, NOT_CONFIGURED or STORE_ERROR. It is a number that
	// writes its name, which keeps the struct free of a second string.
	SegmentStatus SegmentStatus `json:"semaphore_segmentStatus,omitzero"`
}

// Empty reports whether no key is set.
func (m RelayMetadata) Empty() bool { return m == RelayMetadata{} }

func (RelayMetadata) sealedOFREPMetadata() {}

// SegmentStatus is the health of the segment lookups of an answer, for the keys of [RelayMetadata].
type SegmentStatus uint8

// The statuses that an answer reports; the zero value reports none.
const (
	SegmentStatusNone SegmentStatus = iota
	SegmentStatusStale
	SegmentStatusNotConfigured
	SegmentStatusStoreError
)

// MarshalText gives the name of the status, as the map of an answer holds it.
func (s SegmentStatus) MarshalText() ([]byte, error) {
	switch s {
	case SegmentStatusStale:
		return []byte("STALE"), nil
	case SegmentStatusNotConfigured:
		return []byte("NOT_CONFIGURED"), nil
	case SegmentStatusStoreError:
		return []byte("STORE_ERROR"), nil
	case SegmentStatusNone:
		return []byte{}, nil
	}

	return nil, fmt.Errorf("%w: %d", errUnknownSegmentStatus, uint8(s))
}

// MapMetadata is the metadata of a flag that has metadata of its own, with the keys of the relay added: the map is
// the one the evaluation gave (shared and read-only) or a copy of it.
type MapMetadata map[string]any

// Empty reports whether the map has no key.
func (m MapMetadata) Empty() bool { return len(m) == 0 }

func (MapMetadata) sealedOFREPMetadata() {}

// isEmptyMetadata reports whether a result has no metadata to write.
func isEmptyMetadata(m OFREPMetadata) bool { return m == nil || m.Empty() }

// TransformSchema gives the "metadata" member the schema that it has when it is a map: an object with any keys. The
// schema generator reads an interface as any value, which would say less than the encoding writes (huma calls it on
// the type when it builds the schema of the result).
func (*OFREPEvaluateSuccessResponse) TransformSchema(_ huma.Registry, schema *huma.Schema) *huma.Schema {
	if prop, ok := schema.Properties["metadata"]; ok && prop != nil {
		prop.Type = huma.TypeObject
		prop.AdditionalProperties = &huma.Schema{}
	}

	return schema
}
