package semaphore

import (
	"context"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// Health is the controller of the health endpoint.
type Health struct {
	monitoringService service.Monitoring
}

// HealthOutput is the response of the health endpoint.
type HealthOutput struct {
	Body model.HealthResponse
}

// NewHealth is a constructor to create a new controller for the health method.
func NewHealth(monitoring service.Monitoring) *Health {
	return &Health{monitoringService: monitoring}
}

// Handle tells if the relay proxy is ready to serve traffic.
func (h *Health) Handle(_ context.Context, _ *struct{}) (*HealthOutput, error) {
	if h.monitoringService == nil {
		return &HealthOutput{Body: model.HealthResponse{Initialized: false}}, nil
	}

	return &HealthOutput{Body: h.monitoringService.Health()}, nil
}

// compile-time check of the huma handler signature of the method.
var _ func(context.Context, *struct{}) (*HealthOutput, error) = (*Health)(nil).Handle
