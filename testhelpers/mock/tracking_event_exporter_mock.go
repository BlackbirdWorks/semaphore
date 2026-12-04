package mock

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/blackbirdworks/semaphore/exporter"
)

var errUnexpectedTrackingEvent = errors.New("unexpected event type")

// TrackingEventExporter is a mock exporter that records the tracking events it receives.
type TrackingEventExporter struct {
	Err               error
	ExportedEvents    []*exporter.TrackingEvent
	ExpectedNumberErr int
	CurrentNumberErr  int
	once              sync.Once
	mutex             sync.Mutex
	Bulk              bool
}

// Export records the tracking events it receives.
func (m *TrackingEventExporter) Export(
	_ context.Context,
	events []exporter.ExportableEvent,
) error {
	m.once.Do(m.initMutex)
	m.mutex.Lock()
	defer m.mutex.Unlock()

	switch events := any(events).(type) {
	case []exporter.ExportableEvent:
		t := make([]*exporter.TrackingEvent, 0, len(events))
		for _, v := range events {
			te, ok := v.(*exporter.TrackingEvent)
			if !ok {
				return fmt.Errorf("%w: %T", errUnexpectedTrackingEvent, v)
			}

			t = append(t, te)
		}

		m.ExportedEvents = append(m.ExportedEvents, t...)
	case []*exporter.TrackingEvent:
		m.ExportedEvents = append(m.ExportedEvents, events...)
	}

	if m.Err != nil {
		if m.ExpectedNumberErr > m.CurrentNumberErr {
			m.CurrentNumberErr++

			return m.Err
		}
	}

	return nil
}

// GetExportedEvents returns the tracking events recorded by the mock exporter.
func (m *TrackingEventExporter) GetExportedEvents() []exporter.ExportableEvent {
	m.once.Do(m.initMutex)
	m.mutex.Lock()
	defer m.mutex.Unlock()

	trackingEvents := make([]exporter.ExportableEvent, 0, len(m.ExportedEvents))
	for _, event := range m.ExportedEvents {
		trackingEvents = append(trackingEvents, event)
	}

	return trackingEvents
}

// IsBulk reports whether the mock exporter sends events in bulk.
func (m *TrackingEventExporter) IsBulk() bool {
	return m.Bulk
}

func (m *TrackingEventExporter) initMutex() {
	m.mutex = sync.Mutex{}
}
