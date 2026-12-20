package semaphore_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

func Test_retriever_refresh_Handler_no_goff(t *testing.T) {
	t.Parallel()

	ctrl := semaphore.NewForceFlagsRefresh(nil, &metric.Metrics{})
	_, handlerErr := ctrl.Handle(t.Context(), &semaphore.RetrieverRefreshInput{})
	require.Error(t, handlerErr)
	assert.Equal(
		t,
		"getting the flag set of the refresh: code=500, message=flagset manager is not initialized",
		handlerErr.Error(),
	)
}

func Test_retriever_refresh_Handler_valid(t *testing.T) {
	t.Parallel()

	// the clock of the package is one static instant: a child process holds the clock, and a second passes before
	// the forced refresh
	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		cfg := relaymock.FileConfig("../../../../testdata/flag-config.yaml")
		flagsetManager := relaymock.NewDefault(t, &cfg)

		// Get the default flagset to check refresh date
		defaultFlagset := flagsetManager.Client("default")
		previousRefresh := defaultFlagset.CacheRefreshDate()

		ctl.StepWall(time.Second)

		ctrl := semaphore.NewForceFlagsRefresh(flagsetManager, &metric.Metrics{})
		_, handlerErr := ctrl.Handle(t.Context(), &semaphore.RetrieverRefreshInput{})
		require.NoError(t, handlerErr)

		assert.Equal(t, previousRefresh.Add(time.Second), defaultFlagset.CacheRefreshDate())
	})
}

// The span of the refresh goes to the provider the controller was given.
func Test_retriever_refresh_Handler_span(t *testing.T) {
	t.Parallel()

	cfg := relaymock.FileConfig("../../../../testdata/flag-config.yaml")
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	ctrl := semaphore.NewForceFlagsRefresh(
		relaymock.NewDefault(t, &cfg), &metric.Metrics{}, semaphore.WithTracing(tracing.New(provider, nil, nil)))
	_, err := ctrl.Handle(t.Context(), &semaphore.RetrieverRefreshInput{})
	require.NoError(t, err)

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, "retrieverRefresh", spans[0].Name())
}

const codeBuildFailed = "build-failed"

// refresherResolver is a resolver that polls on request.
type refresherResolver struct {
	service.FlagSetResolver

	err     error
	outcome service.RefreshOutcome
}

func (r *refresherResolver) Refresh(context.Context) (service.RefreshOutcome, error) {
	return r.outcome, r.err
}

// The refresh answers what the poll found, and maps the failures of the request to a status.
func Test_retriever_refresh_Handler_polls(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantBody semaphore.RetrieverRefreshResponse
		name     string
		wantErr  string
		resolver refresherResolver
	}{
		{
			name: "a new generation",
			resolver: refresherResolver{outcome: service.RefreshOutcome{
				Result: service.PollUpdated, Generation: 4, Changed: true, Applied: true, AppliedGeneration: 4,
			}},
			wantBody: semaphore.RetrieverRefreshResponse{
				Result: service.PollUpdated, Generation: 4, Changed: true, Refreshed: true, Reason: "",
				Applied: new(true), AppliedGeneration: 4,
				Rejection: "",
			},
		},
		{
			name: "nothing new",
			resolver: refresherResolver{outcome: service.RefreshOutcome{
				Result: service.PollNotModified, Generation: 4, Applied: true, AppliedGeneration: 4,
			}},
			wantBody: semaphore.RetrieverRefreshResponse{
				Result: service.PollNotModified, Generation: 4, Refreshed: true, Reason: "", Changed: false,
				Applied: new(true), AppliedGeneration: 4,
				Rejection: "",
			},
		},
		{
			name: "a poll that failed is an answer",
			resolver: refresherResolver{outcome: service.RefreshOutcome{
				Result: service.PollError, Reason: "timeout", Generation: 4, Applied: true,
				AppliedGeneration: 3,
			}},
			wantBody: semaphore.RetrieverRefreshResponse{
				Result: service.PollError, Reason: "timeout", Generation: 4,
				Refreshed: false, Changed: false, Applied: new(true), AppliedGeneration: 3,
				Rejection: "",
			},
		},
		{
			name: "a generation the engine rejected",
			resolver: refresherResolver{outcome: service.RefreshOutcome{
				Result: service.PollUpdated, Generation: 5, Changed: true, Applied: false, AppliedGeneration: 5,
				Rejection: codeBuildFailed,
			}},
			wantBody: semaphore.RetrieverRefreshResponse{
				Result: service.PollUpdated, Generation: 5, Changed: true, Refreshed: true, Reason: "",
				Applied: new(false), AppliedGeneration: 5, Rejection: codeBuildFailed,
			},
		},
		{
			name:     "the relay does not poll",
			resolver: refresherResolver{err: fmt.Errorf("stopped: %w", service.ErrNotPolling)},
			wantErr:  "refreshing on request: code=503, message=the relay is not polling its flag sources",
		},
		{
			name:     "the request ended first",
			resolver: refresherResolver{err: context.Canceled},
			wantErr:  "refreshing on request: code=504, message=the request ended before the poll did",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctrl := semaphore.NewForceFlagsRefresh(&tt.resolver, &metric.Metrics{})

			out, err := ctrl.Handle(t.Context(), &semaphore.RetrieverRefreshInput{})
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, out.Body)
		})
	}
}

// The field names of the answer are the contract of the endpoint: they are pinned here, whatever the types behind them.
func Test_retriever_refresh_answer_field_names(t *testing.T) {
	t.Parallel()

	body := semaphore.RetrieverRefreshResponse{
		Result: service.PollUpdated, Reason: "r", Generation: 3, Changed: true, Refreshed: true,
		Applied: new(false), AppliedGeneration: 2, Rejection: codeBuildFailed,
	}

	data, err := jsonv2.Marshal(body, jsonkit.Wire())
	require.NoError(t, err)

	assert.JSONEq(t, `{"result":"updated","reason":"r","generation":3,"changed":true,"refreshed":true,`+
		`"applied":false,"appliedGeneration":2,"rejection":"build-failed"}`, string(data))
}

// Capabilities states that the resolver polls on request.
func (r *refresherResolver) Capabilities() service.ResolverCapabilities {
	return service.ResolverCapabilities{Refresher: r}
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (r *refresherResolver) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return r.Refresh(ctx)
}
