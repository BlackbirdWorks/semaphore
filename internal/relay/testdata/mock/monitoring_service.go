package mock

import (
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// MockMonitoringService is a mock implementation for testing error scenarios
type MockMonitoringService struct {
	service.NoProbes

	HealthResponse model.HealthResponse
	InfoResponse   model.InfoResponse
	InfoError      error
}

func (m *MockMonitoringService) Health() model.HealthResponse {
	return m.HealthResponse
}

func (m *MockMonitoringService) Info() (model.InfoResponse, error) {
	return m.InfoResponse, m.InfoError
}
