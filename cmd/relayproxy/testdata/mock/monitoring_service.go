package mock

import (
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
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
