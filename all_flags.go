package semaphore

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// GetFlagStates is evaluating all the flags in flagsToEvaluate based on the context provided.
// If flagsToEvaluate is nil or empty, it will evaluate all the flags available in Semaphore.
func (g *Client) GetFlagStates(
	evaluationCtx ffcontext.Context,
	flagsToEvaluate []string,
) flagstate.AllFlags {
	if g == nil {
		return flagstate.AllFlags{}
	}

	if g.config.Offline {
		return flagstate.NewAllFlags()
	}

	// the enrichment is merged into the context once for every flag, not once per flag
	prepared := flagdef.PrepareContext(evaluationCtx, g.evaluationEnrichment())
	flagCtx := flagdef.Context{
		DefaultSdkValue: nil,
		Service:         g.evaluationService,
		Segments:        g.config.SegmentProvider,
	}
	// one clock read for the request: every state of the answer carries the same timestamp
	evaluatedAt := clock.Now()

	// Evaluate only the flags in flagsToEvaluate
	if len(flagsToEvaluate) != 0 {
		flagStates := flagstate.NewAllFlagsSized(len(flagsToEvaluate))

		for _, key := range flagsToEvaluate {
			currentFlag, err := g.retrieverManager.GetFlag(key)
			if err != nil {
				// We ignore flags in error
				continue
			}

			state := flagstate.FromFlagEvaluationAt(evaluatedAt, key, prepared, flagCtx, currentFlag)
			state.Metadata = flagdef.CloneMetadata(state.Metadata)
			flagStates.AddFlag(key, &state)
		}

		return flagStates
	}

	// Evaluate all the flags
	// the flags are only read to be evaluated, so they are not copied.
	flags, err := g.GetFlagsFromCacheReadOnly()
	if err != nil {
		return flagstate.AllFlags{}
	}

	allFlags := flagstate.NewAllFlagsSized(len(flags))

	for key, currentFlag := range flags {
		state := flagstate.FromFlagEvaluationAt(evaluatedAt, key, prepared, flagCtx, currentFlag)
		state.Metadata = flagdef.CloneMetadata(state.Metadata)

		allFlags.AddFlag(key, &state)
	}

	return allFlags
}

// AllFlagsState return a flagstate.AllFlags that contains all the flags for a specific user.
func (g *Client) AllFlagsState(evaluationCtx ffcontext.Context) flagstate.AllFlags {
	if g == nil {
		return flagstate.AllFlags{}
	}

	return g.GetFlagStates(evaluationCtx, []string{})
}

// GetFlagsFromCache returns all the flags present in the cache with their
// current state when calling this method. If cache hasn't been initialized, an
// error reporting this is returned.
func (g *Client) GetFlagsFromCache() (map[string]flagdef.Flag, error) {
	return g.GetFlagsFromCacheWithContext(context.Background())
}

// GetFlagsFromCacheReadOnly is GetFlagsFromCache without the deep copy of the flags: the
// flags are the ones the evaluations use. The caller must only read them (evaluate them,
// look at them) and must not change them, nor hand them to code that does.
// It is the cheap way to evaluate every flag again and again, a copy rebuilds the state that
// is memoized for the scheduled rollouts.
func (g *Client) GetFlagsFromCacheReadOnly() (map[string]flagdef.Flag, error) {
	res, err := g.retrieverManager.GetFlagsFromCacheReadOnly(context.Background())
	if err != nil {
		return res, fmt.Errorf("getting the flags from the cache: %w", err)
	}

	return res, nil
}

// GetFlagsFromCacheWithContext returns all the flags present in the cache with their
// current state when calling this method. If cache hasn't been initialized, an
// error reporting this is returned. The provided context is used for the operation.
func (g *Client) GetFlagsFromCacheWithContext(ctx context.Context) (map[string]flagdef.Flag, error) {
	res, err := g.retrieverManager.GetFlagsFromCache(ctx)
	if err != nil {
		return res, fmt.Errorf("getting the flags from the cache: %w", err)
	}

	return res, nil
}
