package flagdef

import (
	"maps"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	anonymous = "anonymous"
)

// EnrichedContext is an evaluation context seen with the evaluation context enrichment merged
// in its custom attributes (the enrichment wins over the attributes with the same name).
// It is a copy-on-enrich view: the context of the caller is never modified, so it can safely
// be shared by concurrent evaluations.
type EnrichedContext struct {
	ffcontext.Context

	merged       ffcontext.EvaluationContext
	hasProtected bool
	// hasAnonymous is true when the enrichment sets the "anonymous" attribute.
	hasAnonymous bool
}

// NewEnrichedContext returns an EnrichedContext view of ctx with the enrichment merged in its
// custom attributes. The context of the caller is never modified.
func NewEnrichedContext(ctx ffcontext.Context, enrichment map[string]any) *EnrichedContext {
	baseCustom := ctx.GetCustom()
	custom := make(map[string]any, len(baseCustom)+len(enrichment))
	maps.Copy(custom, baseCustom)
	maps.Copy(custom, enrichment)
	// the map is new and belongs to the view alone: nobody else holds it
	merged := ffcontext.AdoptEvaluationContext(ctx.GetKey(), custom)
	hasProtectedd := ffcontext.HasReservedKey(enrichment)
	_, hasAnonymous := enrichment[anonymous]

	return &EnrichedContext{
		Context: ctx, merged: merged, hasProtected: hasProtectedd, hasAnonymous: hasAnonymous,
	}
}

// GetCustom returns the attributes of the context with the enrichment merged in.
func (e *EnrichedContext) GetCustom() map[string]any { return e.merged.GetCustom() }

// AddCustomAttribute adds the attribute to the enriched view only.
func (e *EnrichedContext) AddCustomAttribute(name string, value any) {
	e.merged.AddCustomAttribute(name, value)

	// the two answers that read the merged attributes only when the enrichment holds their key: a key that is added
	// afterwards counts too
	if name == anonymous {
		e.hasAnonymous = true
	}

	if name == ffcontext.ReservedKey || name == ffcontext.LegacyReservedKey {
		e.hasProtected = true
	}
}

// ExtractProtectedFields reads the protected fields where the enrichment can have set them.
func (e *EnrichedContext) ExtractProtectedFields() ffcontext.ContextSpecifics {
	if e.hasProtected {
		return e.merged.ExtractProtectedFields()
	}

	return e.Context.ExtractProtectedFields()
}

// IsAnonymous is the merged "anonymous" attribute when the enrichment sets it (as it was when the
// enrichment was written in the context of the caller), the status of the context otherwise.
func (e *EnrichedContext) IsAnonymous() bool {
	if e.hasAnonymous {
		return e.merged.IsAnonymous()
	}

	return e.Context.IsAnonymous()
}
