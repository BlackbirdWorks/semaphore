package retriever

import (
	"context"
	"log/slog"
)

// Managed is a retriever seen through the one contract that the manager and the command line use: the optional
// behaviour of a retriever (its Init, its Shutdown and Status, its output format) is looked up once, by [Adapt], and
// the rest of the code calls plain methods. A retriever that has none of the optional behaviour is initialised and
// shut down by doing nothing, and is always ready.
type Managed struct {
	source    Retriever
	init      func(ctx context.Context, logger *slog.Logger, flagset *string) error
	lifecycle CommonInitializableRetriever
	hinter    FormatHinter
	flagset   bool
}

// Adapt looks up what the retriever can do. This is the one place that does so, and it is not a lookup of an optional
// capability of a port that a wrapper could lose: the retriever contract has three generations of Init (a legacy
// logger, a structured logger, a structured logger with a flagset) behind the one-method port [Retriever], which user
// code implements, so the generation is a dispatch on the version of the contract, as the exporter has.
func Adapt(r Retriever) Managed {
	managed := Managed{source: r}

	switch typed := r.(type) {
	case InitializableRetrieverLegacy:
		managed.lifecycle = typed
		managed.init = func(ctx context.Context, logger *slog.Logger, _ *string) error {
			return typed.Init(ctx, slog.NewLogLogger(logger.Handler(), slog.LevelError))
		}
	case InitializableRetriever:
		managed.lifecycle = typed
		managed.init = func(ctx context.Context, logger *slog.Logger, _ *string) error {
			return typed.Init(ctx, logger)
		}
	case InitializableRetrieverWithFlagset:
		managed.lifecycle = typed
		managed.flagset = true
		managed.init = typed.Init
	case CommonInitializableRetriever:
		managed.lifecycle = typed
	}

	if hinter, ok := r.(FormatHinter); ok {
		managed.hinter = hinter
	}

	return managed
}

// Source is the retriever that was adapted.
func (m Managed) Source() Retriever { return m.source }

// Retrieve loads the flag configuration.
func (m Managed) Retrieve(ctx context.Context) ([]byte, error) { return m.source.Retrieve(ctx) }

// Init initialises the retriever with the logger and, for a retriever that takes one, the flagset. It does nothing
// for a retriever that cannot be initialised.
func (m Managed) Init(ctx context.Context, logger *slog.Logger, flagset *string) error {
	if m.init == nil {
		return nil
	}

	return m.init(ctx, logger, flagset)
}

// TakesFlagset reports whether Init passes the flagset to the retriever.
func (m Managed) TakesFlagset() bool { return m.flagset }

// Shutdown shuts the retriever down; it does nothing for a retriever that has no lifecycle.
func (m Managed) Shutdown(ctx context.Context) error {
	if m.lifecycle == nil {
		return nil
	}

	return m.lifecycle.Shutdown(ctx)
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
