package model

import (
	jsonv2 "encoding/json/v2"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// JSONType contains all acceptable flag value types.
type JSONType interface {
	float64 | int | string | bool | any | map[string]any
}

// VariationResult contains all the field available in a flag variation result.
//
//nolint:govet // fieldalignment: field order is the key order of the CLI and API output
type VariationResult[T JSONType] struct {
	TrackEvents   bool                     `json:"trackEvents"`
	VariationType string                   `json:"variationType"`
	Failed        bool                     `json:"failed"`
	Version       string                   `json:"version"`
	Reason        flagdef.ResolutionReason `json:"reason"`
	ErrorCode     flagdef.ErrorCode        `json:"errorCode"`
	ErrorDetails  string                   `json:"errorDetails,omitempty"`
	Value         T                        `json:"value"`
	Cacheable     bool                     `json:"cacheable"`
	Metadata      map[string]any           `json:"metadata,omitempty"`
	// SegmentStatus is the health of the segment lookups of the evaluation. It is not part of the JSON output.
	SegmentStatus segment.Status `json:"-"`
	// MetadataOwned is true when Metadata is a map that belongs to this result alone (a caller that wants to add or
	// delete a key may write into it); false when it may be shared with other results, which is read-only. It is not part
	// of the JSON output.
	MetadataOwned bool `json:"-"`
}

// ToJSONStr converts the VariationResult to a JSON string.
func (v VariationResult[T]) ToJSONStr() string {
	content, err := jsonv2.Marshal(v, jsonkit.Wire())
	if err != nil {
		return ""
	}

	return string(content)
}

// RawVarResult is the result of the raw variation call.
// This is used by semaphore.RawVariation functions, this should be used only by internal calls.
type RawVarResult struct { //nolint:govet // fieldalignment: field order is the key order of the CLI and API output
	TrackEvents   bool                     `json:"trackEvents"`
	VariationType string                   `json:"variationType"`
	Failed        bool                     `json:"failed"`
	Version       string                   `json:"version"`
	Reason        flagdef.ResolutionReason `json:"reason"`
	ErrorCode     flagdef.ErrorCode        `json:"errorCode"`
	ErrorDetails  string                   `json:"errorDetails,omitempty"`
	Value         any                      `json:"value"`
	Cacheable     bool                     `json:"cacheable"`
	Metadata      map[string]any           `json:"metadata,omitempty"`
	// SegmentStatus is the health of the segment lookups of the evaluation. It is not part of the JSON output.
	SegmentStatus segment.Status `json:"-"`
	// MetadataOwned is true when Metadata is a map that belongs to this result alone (a caller that wants to add or
	// delete a key may write into it); false when it may be shared with other results, which is read-only. It is not part
	// of the JSON output.
	MetadataOwned bool `json:"-"`
}
