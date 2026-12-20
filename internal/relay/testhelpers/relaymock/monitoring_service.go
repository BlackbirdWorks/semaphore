package relaymock

import (
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// MockMonitoringService is a mock implementation for testing error scenarios.
type MockMonitoringService struct {
	service.NoProbes

	InfoError      error
	InfoResponse   model.InfoResponse
	HealthResponse model.HealthResponse
}

// Health answers HealthResponse.
func (m *MockMonitoringService) Health() model.HealthResponse {
	return m.HealthResponse
}

// Info answers InfoResponse and InfoError.
func (m *MockMonitoringService) Info() (model.InfoResponse, error) {
	return m.InfoResponse, m.InfoError
}
