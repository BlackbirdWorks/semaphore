package mock

import (
	"context"
	"errors"
	"slices"

	"github.com/blackbirdworks/semaphore/exporter"
)

const consumerNameError = "error"

var (
	errError = errors.New("error")
)

type implMockEventStore[T exporter.ExportableEvent] struct {
	store []T
}

// NewEventStore returns an in-memory event store for tests.
func NewEventStore[T exporter.ExportableEvent]() exporter.EventStore[T] {
	store := &implMockEventStore[T]{}

	return store
}

func (*implMockEventStore[T]) AddConsumer(_ string) {
	// nothing to do
}

func (e *implMockEventStore[T]) Add(data T) {
	e.store = append(e.store, data)
}

func (e *implMockEventStore[T]) ProcessPendingEvents(ctx context.Context, consumerID string,
	processFunc func(context.Context, []T) error) error {
	if consumerID == consumerNameError {
		return errError
	}

	// the callee owns the slice it is given (see exporter.EventStore): a copy, so that it cannot change the store
	err := processFunc(ctx, slices.Clone(e.store))
	if err != nil {
		return err
	}

	return nil
}

func (e *implMockEventStore[T]) GetPendingEventCount(consumerName string) (int64, error) {
	if consumerName == consumerNameError {
		return 0, errError
	}

	return int64(len(e.store)), nil
}

func (e *implMockEventStore[T]) GetTotalEventCount() int64 {
	return int64(len(e.store))
}

func (*implMockEventStore[T]) Stop() {
	// nothing to do
}

// SetConsumerLimit does nothing: the store has no limit.
func (*implMockEventStore[T]) SetConsumerLimit(string, int64) {}

// SetSizer does nothing: the store does not measure its events.
func (*implMockEventStore[T]) SetSizer(func(T) int) {}

// PendingBytes is 0: the store does not measure its events.
func (*implMockEventStore[T]) PendingBytes(string) int64 { return 0 }

// ProcessPendingBatches passes all the pending events at once.
func (e *implMockEventStore[T]) ProcessPendingBatches(
	ctx context.Context, consumerID string, _ int64, processFunc func(context.Context, []T) error,
) error {
	return e.ProcessPendingEvents(ctx, consumerID, processFunc)
}

// AddAll adds the events one by one.
func (e *implMockEventStore[T]) AddAll(data []T) { e.store = append(e.store, data...) }

// AddWhileRoom adds every event: the store has no limit.
func (e *implMockEventStore[T]) AddWhileRoom(data []T) int {
	e.store = append(e.store, data...)

	return len(data)
}

// DroppedEvents is 0: the store drops nothing.
func (*implMockEventStore[T]) DroppedEvents() int64 { return 0 }

// HeldBytes is zero: the mock does not measure its events.
func (*implMockEventStore[T]) HeldBytes() int64 { return 0 }

// CleanQueue does nothing.
func (*implMockEventStore[T]) CleanQueue() {}
