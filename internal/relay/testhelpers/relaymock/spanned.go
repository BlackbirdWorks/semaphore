package relaymock

import (
	"context"
	"fmt"
	"maps"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// Spanned is a flag set that answers every evaluation with the same metadata and resolves span attributes, as the flag
// sets of the relay do: the entries of the bootstrap with the ones that a flag adds.
type Spanned struct {
	service.FlagSet

	// Metadata is the metadata of every answer.
	Metadata map[string]any
	base     *spanattr.Set
	flags    map[string]*spanattr.Set
	// Missing is the key of the flag that does not exist: its evaluation fails with the error "flag not found".
	Missing string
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

// RawVariation answers true with a copy of the metadata: the answer of an evaluation belongs to its caller. The flag
// that does not exist is answered as the evaluator of the relay does ([flagruntime.Evaluator.RawVariation]): the
// default of the caller as the value, the variation SdkDefault, the error code FLAG_NOT_FOUND, track events on (what
// an empty flag reports) and an error that wraps [flagruntime.ErrFlagNotPresent]. The test of the semaphore handler
// that serves the real evaluator beside this one keeps the two from drifting.
func (s *Spanned) RawVariation(
	_ context.Context, key string, _ ffcontext.Context, sdkDefault any,
) (model.RawVarResult, error) {
	if s.Missing != "" && key == s.Missing {
		return model.RawVarResult{
			Value: sdkDefault, Reason: flagdef.ReasonError, ErrorCode: flagdef.ErrorCodeFlagNotFound,
			VariationType: flagdef.VariationSDKDefault, Failed: true, TrackEvents: true,
			Version: "", ErrorDetails: "", Cacheable: false, Metadata: nil, SegmentStatus: segment.StatusNone,
			MetadataOwned: false,
		}, fmt.Errorf("flag %v %w", key, flagruntime.ErrFlagNotPresent)
	}

	return model.RawVarResult{
		Value: true, VariationType: "on", Reason: "STATIC", Metadata: maps.Clone(s.Metadata),
		TrackEvents: false, Failed: false, Version: "", ErrorCode: "", ErrorDetails: "", Cacheable: false,
		SegmentStatus: segment.StatusNone, MetadataOwned: false,
	}, nil
}

// GetFlagStates answers one flag, "f".
func (s *Spanned) GetFlagStates(ctx context.Context, evalCtx ffcontext.Context, _ []string) flagstate.AllFlags {
	return s.AllFlagsState(ctx, evalCtx)
}

// AllFlagsState answers one flag, "f".
func (s *Spanned) AllFlagsState(_ context.Context, _ ffcontext.Context) flagstate.AllFlags {
	all := flagstate.NewAllFlags()
	all.AddFlag(
		"f",
		&flagstate.FlagState{
			Value: true, VariationType: "on", Reason: "STATIC", Metadata: maps.Clone(s.Metadata),
			Timestamp: 0, TrackEvents: false, Failed: false, ErrorCode: "", ErrorDetails: "",
			SegmentStatus: segment.StatusNone,
		},
	)

	return all
}
