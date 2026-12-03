package flagdef

import (
	"context"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// Context holds the per-evaluation settings of a flag: the context enrichment, the SDK default value and
// the Service that owns the evaluation caches.
type Context struct {
	// EvaluationContextEnrichment will be merged with the evaluation context sent during the evaluation.
	// It is useful to add common attributes to all the evaluation, such as a server version, environment, ...
	//
	// All those fields will be included in the custom attributes of the evaluation context,
	// if in the evaluation context you have a field with the same name, it will override the common one.
	// Default: nil
	EvaluationContextEnrichment map[string]any `json:"evaluationContextEnrichment,omitempty"`

	// DefaultSdkValue is the default value of the SDK when calling the variation.
	DefaultSdkValue any `json:"defaultSdkValue,omitzero"`

	// Service owns the caches that evaluating the flag uses. A client creates one and passes it
	// here for every evaluation, so that the evaluations share the parsed queries and nothing else
	// does. It is required: InternalFlag.Value returns an error resolution when it is nil.
	Service *Service `json:"-"`

	// Segments answers the membership questions of the segment() terms of the rules. Without one, the lookups
	// are not answered: a segment is not a member by default (unknown for a segment with OnErrorUnknown, then the
	// rule does not match unless it says onError: match) and the evaluation reports segment.StatusNotConfigured.
	// The provider is called from the evaluating goroutine.
	Segments segment.Provider `json:"-"`

	// SegmentCatalog (optional) is the catalog of the segments of this evaluation, in place of the one of the
	// Service: the relay proxy has one for each flag set. Its static segments are answered from memory, with no call
	// to Segments and no allocation. Nil means the catalog of the Service.
	SegmentCatalog *segment.Catalog `json:"-"`

	// RequestContext is the context of the request that is evaluated: the membership lookups honour its
	// cancellation and deadline. Nil means context.Background().
	//
	//nolint:containedctx // Value has no context parameter: the context travels with the per-evaluation settings
	RequestContext context.Context `json:"-"`
}

// AddIntoEvaluationContextEnrichment adds a key and value to the evaluation context enrichment.
func (s *Context) AddIntoEvaluationContextEnrichment(key string, value any) {
	if s.EvaluationContextEnrichment == nil {
		s.EvaluationContextEnrichment = make(map[string]any)
	}

	s.EvaluationContextEnrichment[key] = value
}
