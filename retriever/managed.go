package retriever

import (
	"context"
	"fmt"
)

// Managed is a retriever seen through the one contract that the manager and the command line use: the optional
// behaviour of a retriever (its Init, its Shutdown and Status, its output format) is looked up once, by [Adapt], and
// the rest of the code calls plain methods. A retriever that has none of the optional behaviour is initialised and
// shut down by doing nothing, and is always ready.
type Managed struct {
	// Source is the retriever that was adapted.
	Source Retriever
	// init is the Init of the lifecycle, held as a function so that its error is returned as the retriever made it.
	init      func(ctx context.Context, flagset *string) error
	lifecycle InitializableRetriever
	hinter    FormatHinter
}

// Adapt looks up what the retriever can do. This is the one place that does so: the retriever contract is the
// one-method port [Retriever], which user code implements, with the optional [InitializableRetriever] lifecycle and
// the optional [FormatHinter].
func Adapt(r Retriever) Managed {
	managed := Managed{Source: r}

	if lifecycle, ok := r.(InitializableRetriever); ok {
		managed.lifecycle = lifecycle
		managed.init = lifecycle.Init
	}

	if hinter, ok := r.(FormatHinter); ok {
		managed.hinter = hinter
	}

	return managed
}

// Init initialises the retriever with the flagset. It does nothing for a retriever that cannot be initialised.
func (m Managed) Init(ctx context.Context, flagset *string) error {
	if m.init == nil {
		return nil
	}

	return m.init(ctx, flagset)
}

// Shutdown shuts the retriever down; it does nothing for a retriever that has no lifecycle.
func (m Managed) Shutdown(ctx context.Context) error {
	if m.lifecycle == nil {
		return nil
	}

	err := m.lifecycle.Shutdown(ctx)
	if err != nil {
		return fmt.Errorf("shutting down the retriever: %w", err)
	}

	return nil
}

// Ready reports whether the retriever may be used: a retriever without a status is always ready.
func (m Managed) Ready() bool {
	return m.lifecycle == nil || m.lifecycle.Status() == RetrieverReady
}

// OutputFormat is the format that the retriever declares for its bytes, or the fallback when it declares none.
func (m Managed) OutputFormat(fallback string) string {
	if m.hinter != nil {
		if hint := m.hinter.OutputFormat(); hint != "" {
			return hint
		}
	}

	return fallback
}
