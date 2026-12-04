package mock

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// ExporterMock is the interface implemented by the exporter mocks.
type ExporterMock interface {
	exporter.Exporter
	GetExportedEvents() []exporter.ExportableEvent
}

// Exporter is a mock exporter that records the events it exports.
type Exporter struct {
	Err            error
	ExportedEvents []exporter.ExportableEvent
	// receivedLoggers are the loggers that the calls found in their context, in call order.
	receivedLoggers   []*slog.Logger
	ExpectedNumberErr int
	CurrentNumberErr  int
	once              sync.Once
	mutex             sync.Mutex
	Bulk              bool
}

// Export records the events and returns the configured error.
func (m *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	m.once.Do(m.initMutex)
	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.receivedLoggers = append(m.receivedLoggers, logctx.From(ctx))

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

// GetReceivedLoggers returns the logger that each call of Export found in its context.
func (m *Exporter) GetReceivedLoggers() []*slog.Logger {
	m.once.Do(m.initMutex)
	m.mutex.Lock()
	defer m.mutex.Unlock()

	return slices.Clone(m.receivedLoggers)
}

// IsBulk reports whether the mock exporter sends events in bulk.
func (m *Exporter) IsBulk() bool {
	return m.Bulk
}

func (m *Exporter) initMutex() {
	m.mutex = sync.Mutex{}
}
