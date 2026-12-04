package mock

import (
	"context"
	"log/slog"
	"sync"

	"github.com/blackbirdworks/semaphore/exporter"
)

// ExporterMock is the interface implemented by the exporter mocks.
type ExporterMock interface {
	exporter.Exporter
	GetExportedEvents() []exporter.ExportableEvent
}

// Exporter is a mock exporter that records the events it exports.
type Exporter struct {
	Err               error
	ExportedEvents    []exporter.ExportableEvent
	ExpectedNumberErr int
	CurrentNumberErr  int
	once              sync.Once
	mutex             sync.Mutex
	Bulk              bool
}

// Export records the events and returns the configured error.
func (m *Exporter) Export(
	_ context.Context,
	_ *slog.Logger,
	events []exporter.ExportableEvent,
) error {
	m.once.Do(m.initMutex)
	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.ExportedEvents = append(m.ExportedEvents, events...)
	if m.Err != nil {
		if m.ExpectedNumberErr > m.CurrentNumberErr {
			m.CurrentNumberErr++

			return m.Err
		}
	}

	return nil
}

// GetExportedEvents returns the events recorded by the mock exporter.
func (m *Exporter) GetExportedEvents() []exporter.ExportableEvent {
	m.once.Do(m.initMutex)
	m.mutex.Lock()
	defer m.mutex.Unlock()

	return m.ExportedEvents
}

// IsBulk reports whether the mock exporter sends events in bulk.
func (m *Exporter) IsBulk() bool {
	return m.Bulk
}

func (m *Exporter) initMutex() {
	m.mutex = sync.Mutex{}
}
