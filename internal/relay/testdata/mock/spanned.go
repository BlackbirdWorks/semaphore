package mock

import (
	"context"
	"maps"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// Spanned is a flag set that answers every evaluation with the same metadata and resolves span attributes, as the flag
// sets of the relay do: the entries of the bootstrap with the ones that a flag adds.
type Spanned struct {
	service.FlagSet

	// Metadata is the metadata of every answer.
	Metadata map[string]any
	// Missing is the key of the flag that does not exist: its evaluation fails with the error "flag not found".
	Missing string
	base    *spanattr.Set
	flags   map[string]*spanattr.Set
}

// NewSpanned returns the flag set. perFlag are the entries that flags add to base.
func NewSpanned(
	metadata map[string]any, base *spanattr.AttributeLists, perFlag map[string]*spanattr.AttributeLists,
) *Spanned {
	spanned := &Spanned{Metadata: metadata, base: spanattr.Resolve(base, nil, nil), flags: map[string]*spanattr.Set{}}

	for key, extra := range perFlag {
		spanned.flags[key] = spanattr.Resolve(base, extra, nil)
	}

	return spanned
}

// Capabilities implements [service.FlagSet]: the span attributes, and nothing else.
func (s *Spanned) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Spans: s}
}

// SpanAttributes implements [service.SpanAttributer].
func (s *Spanned) SpanAttributes(flagKey string) *spanattr.Set {
	if own, ok := s.flags[flagKey]; ok {
		return own
	}

	return s.base
}

// BaseSpanAttributes implements [service.SpanAttributer].
func (s *Spanned) BaseSpanAttributes() *spanattr.Set { return s.base }

// RawVariation answers true with a copy of the metadata: the answer of an evaluation belongs to its caller.
func (s *Spanned) RawVariation(
	_ context.Context, key string, _ ffcontext.Context, _ any,
) (model.RawVarResult, error) {
	if s.Missing != "" && key == s.Missing {
		return model.RawVarResult{
			Reason: flagdef.ReasonError, ErrorCode: flagdef.ErrorCodeFlagNotFound,
			VariationType: flagdef.VariationSDKDefault, Failed: true,
		}, nil
	}

	return model.RawVarResult{
		Value: true, VariationType: "on", Reason: "STATIC", Metadata: maps.Clone(s.Metadata),
	}, nil
}

// GetFlagStates answers one flag, "f".
func (s *Spanned) GetFlagStates(_ context.Context, _ ffcontext.Context, _ []string) flagstate.AllFlags {
	return s.AllFlagsState(context.Background(), nil)
}

// AllFlagsState answers one flag, "f".
func (s *Spanned) AllFlagsState(_ context.Context, _ ffcontext.Context) flagstate.AllFlags {
	all := flagstate.NewAllFlags()
	all.AddFlag("f", &flagstate.FlagState{Value: true, VariationType: "on", Reason: "STATIC", Metadata: maps.Clone(s.Metadata)})

	return all
}
