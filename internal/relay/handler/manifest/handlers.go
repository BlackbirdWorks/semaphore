package manifest

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/flagmanifest"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	manifestCapabilitiesHeader = "X-Manifest-Capabilities"
	manifestCapabilitiesValue  = "read"
)

// Ctrl is the controller of the manifest endpoint.
type Ctrl struct {
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
	tracing        tracing.Providers
}

// NewManifest returns the handler that serves the flag manifest of a flagset.
func NewManifest(
	flagsetManager service.FlagSetResolver, metrics *metric.Metrics, opts ...controller.Option,
) *Ctrl {
	return &Ctrl{
		flagsetManager: flagsetManager,
		metrics:        metrics,
		tracing:        controller.TracingOf(opts),
	}
}

// Input is the request of the manifest endpoint.
type Input struct {
	controller.Request
}

// Output is the response of the manifest endpoint.
type Output struct {
	Capabilities string `header:"X-Manifest-Capabilities"`
	Body         model.ManifestSuccessResponse
}

// GetManifest returns the flags configured in Semaphore as an OpenFeature flag manifest: the active flags,
// the archived flags are excluded.
func (m *Ctrl) GetManifest(ctx context.Context, in *Input) (*Output, error) {
	ctx, span := m.tracing.StartSpan(ctx, "getManifest")
	defer span.End()

	flagset, httpErr := helper.RequestFlagSet(ctx, m.flagsetManager, in.APIKey())
	if httpErr != nil {
		return nil, fmt.Errorf("getting the flag set of the manifest: %w", httpErr)
	}

	logger := requestlog.From(ctx)

	flags, err := flagset.GetFlagsFromCacheWithContext(ctx)
	if err != nil {
		logger.LogAttrs(
			ctx,
			slog.LevelError,
			"error while getting flags from cache",
			slogkit.Err(err),
		)

		return nil, fmt.Errorf(
			"reading the flags of the manifest: %w",
			helper.NewHTTPError(http.StatusInternalServerError, "error while getting flags from cache"),
		)
	}

	//nolint:contextcheck // flagmanifest builds manifest definitions without an operation context
	manifest, err := flagmanifest.GenerateDefinitionFromFlags(flags, flagmanifest.WithLogger(logger))
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError, "error while generating manifest", slogkit.Err(err))

		return nil, fmt.Errorf(
			"generating the manifest: %w",
			helper.NewHTTPError(http.StatusInternalServerError, "error while generating manifest"),
		)
	}

	responses := make([]model.ManifestDefinitionSuccessResponse, 0, len(manifest))
	for k, v := range manifest {
		responses = append(responses, model.ManifestDefinitionSuccessResponse{
			Key:          k,
			FlagType:     v.FlagType,
			DefaultValue: v.DefaultValue,
			Description:  v.Description,
		})
	}

	slices.SortFunc(responses, func(a, b model.ManifestDefinitionSuccessResponse) int {
		return cmp.Compare(a.Key, b.Key)
	})
	m.metrics.IncGetManifestCall()

	return &Output{
		Capabilities: manifestCapabilitiesValue,
		Body:         model.ManifestSuccessResponse{Flags: responses},
	}, nil
}
