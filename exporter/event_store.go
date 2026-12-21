package exporter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

const (
	// eventStoreGrowth is the room kept for the events added while the store is compacted (a factor).
	eventStoreGrowth = 2
	// minEventStoreCapacity is the smallest capacity given to a compacted store.
	minEventStoreCapacity = 256
)

const minOffset = int64(math.MinInt64)

// minRetainedCapacity is the capacity of the array of an empty store that is kept; a bigger one is released.
const minRetainedCapacity = 1024

var (
	errConsumerWithName    = errors.New("consumer with name")
	errInvalidOffsetOffset = errors.New("invalid offset: offset")
)

var _ EventStore[*FeatureEvent] = (*memoryEventStore[*FeatureEvent])(nil)

type memoryEventStore[T ExportableEvent] struct {
	// consumers is a map of consumers with their name as key
	consumers map[string]*consumer
	// consumerList mirrors the values of consumers for allocation-free, hash-free iteration on hot paths.
	consumerList []*consumer
	// stopPeriodicCleaning is a channel to stop the periodic cleaning goroutine
	stopPeriodicCleaning chan struct{}
	// sizer gives the size of an event, for the byte limit of the consumers; nil when no consumer has one.
	sizer func(T) int
	// onDrop is called (outside of the lock) with the total number of dropped events, each time
	// events have been dropped. It must be cheap and non-blocking.
	onDrop func(totalDropped int64)
	// events is a list of events to store
	events []EventStoreItem[T]
	// lastOffset is the last offset used for the Event store
	lastOffset int64
	// totalBytes is the size of every event ever stored (see EventStoreItem.Cum).
	totalBytes int64
	// flushSeq numbers the flushes of ProcessPendingBatches.
	flushSeq atomic.Uint64
	// cleanQueueInterval is the duration between each cleaning
	cleanQueueInterval time.Duration
	// maxEvents is the hard limit of events kept in the store, 0 means unlimited.
	maxEvents int64
	// maxBytes is the hard limit of the size of the events kept in the store (see SetSizer), 0 means unlimited; the
	// store has no byte limit without a sizer.
	maxBytes int64
	// dropped is the number of events rejected because the store was full.
	dropped atomic.Int64
	// mutex to protect the events and consumers
	mutex sync.RWMutex
	// stopOnce guarantees that we close stopPeriodicCleaning only once, Stop() is reachable
	// from the exporter manager and directly from the tests.
	stopOnce sync.Once
	// cleaner joins the goroutine of the periodic cleaning: it only takes the lock of the store, which nobody holds
	// while an exporter runs, so Stop waits for it without a deadline.
	cleaner sync.WaitGroup
}

// EventList is a list of evaluation events of type T.
type EventList[T ExportableEvent] struct {
	Events        []T
	InitialOffset int64
	NewOffset     int64
}

// EventStore is the interface to store events and consume them.
// It is a simple implementation of a queue with offsets.
type EventStore[T ExportableEvent] interface {
	// AddConsumer is adding a new consumer to the Event store.
	// note that you can't add a consumer after the Event store has been started.
	AddConsumer(consumerID string)

	// Add is adding item of type T in the Event store.
	Add(data T)

	// GetPendingEventCount is returning the number items available in the Event store for this consumer.
	GetPendingEventCount(consumerID string) (int64, error)

	// GetTotalEventCount returns the total number of events in the store.
	GetTotalEventCount() int64

	// ProcessPendingEvents is processing all the available item in the Event store for this consumer
	// with the process events function in parameter. The slice handed to the function is made for this call and
	// shared with nobody (neither the store nor another call): the function, and the exporter behind it, may keep it
	// and reorder it. A failed call hands the same events again in a new slice, in their order.
	ProcessPendingEvents(
		ctx context.Context,
		consumerID string,
		processEventsFunc func(context.Context, []T) error,
	) error

	// Stop is closing the Event store and stop the periodic cleaning.
	Stop()

	ConsumerLimiter
	BatchProcessor[T]
	BulkAdder[T]
	QueueKeeper
}

// ConsumerLimiter is the part of the [EventStore] port that limits the events kept for each consumer.
type ConsumerLimiter interface {
	// SetConsumerLimit sets the maximum number of events that the consumer may have pending; 0 removes the limit.
	// A store without a limit per consumer ignores it.
	SetConsumerLimit(consumerID string, limit int64)
}

// BatchProcessor is the part of the [EventStore] port that hands the pending events over in batches of a size in bytes.
type BatchProcessor[T ExportableEvent] interface {
	// SetSizer makes the store keep the size of each event it is given, so that PendingBytes and
	// ProcessPendingBatches can use it. It is called before the first event is added. A store that does not
	// measure its events ignores it.
	SetSizer(sizer func(T) int)

	// PendingBytes is the size of the events of the consumer that are not consumed yet (0 for a store that does
	// not measure them).
	PendingBytes(consumerID string) int64

	// ProcessPendingBatches is ProcessPendingEvents for batches of at most maxBytes (an event larger than that is
	// a batch of its own). A store that cannot cut batches passes all the pending events at once. As for
	// ProcessPendingEvents, the slice of each call is made for it and shared with nobody.
	ProcessPendingBatches(
		ctx context.Context, consumerID string, maxBytes int64, processEventsFunc func(context.Context, []T) error,
	) error
}

// BulkAdder is the part of the [EventStore] port that adds several events at once.
type BulkAdder[T ExportableEvent] interface {
	// AddAll is Add for several events, with one lock acquisition. A store without a faster way adds them one by
	// one.
	AddAll(data []T)

	// AddWhileRoom adds the events of the beginning of data that fit, without dropping or evicting anything, and
	// returns how many it added. A store without a limit adds all of them.
	AddWhileRoom(data []T) int
}

// QueueKeeper is the part of the [EventStore] port that reports and releases the queue.
type QueueKeeper interface {
	// DroppedEvents is the number of events dropped because the store was full (0 for a store without a limit).
	DroppedEvents() int64

	// CleanQueue releases the events that every consumer has already processed.
	CleanQueue()

	// HeldBytes is the size of the events the store holds, the ones every consumer has processed and the store has
	// not released yet included; an event held for several consumers counts once (0 for a store that does not
	// measure its events).
	HeldBytes() int64
}

// EventStoreItem is an item of the event store that wraps one event of type T.
type EventStoreItem[T ExportableEvent] struct {
	Data   T
	Offset int64
	// Cum is the size of the events stored up to this one, this one included, since the store was created; Size is
	// the size of this one (see SetSizer). Both are zero when the store has no sizer.
	Cum  int64
	Size int
}

// consumer serializes ProcessPendingEvents calls for a single consumer.
// Lock ordering: consumer.mutex must always be acquired before memoryEventStore.mutex.
// Never acquire consumer.mutex while holding memoryEventStore.mutex.
type consumer struct {
	Offset int64
	// offsetBytes is the cumulative size of all events up to and including Offset, so PendingBytes is O(1).
	offsetBytes int64
	// limit is the maximum number of pending events of the consumer, 0 means no limit of its own
	// (see SetConsumerLimit). The events of the batch being exported are not given up, so while a batch is in
	// flight the consumer can hold its limit plus that batch.
	limit int64
	// inFlight is the offset of the last event of the batch being exported (minOffset when none): those events are
	// delivered, so the limit does not count them as given up.
	inFlight int64
	// pullsAll is set while the batch in flight is the whole backlog of the consumer (ProcessPendingEvents): it
	// cannot be spared by a full store, which would stay full for as long as that call lasts.
	pullsAll bool
	mutex    sync.Mutex
}

// NewEventStore creates an event store without any limit on the number of events it keeps.
// Prefer NewEventStoreWithLimit for anything that must be memory stable.
func NewEventStore[T ExportableEvent](cleanQueueInterval time.Duration) EventStore[T] {
	return NewEventStoreWithLimit[T](cleanQueueInterval, 0, nil)
}

// NewEventStoreWithLimit creates an event store that keeps at most maxEvents events
// (0 means unlimited).
//
// Drop policy: when the store is full the NEW event is dropped (drop-newest). Events already
// stored are never discarded, so a batch that a consumer is exporting (or retrying) is never
// invalidated and the order of the events is preserved; the cost of a drop is O(1) and does not
// touch the consumers' offsets. Every drop is counted (see DroppedEvents) and reported to onDrop.
// A store only fills up when a consumer is not able to keep up (exporter slow or failing): the
// events lost are the ones that arrive while the exporter is unavailable, which is also what
// would be lost with a drop-oldest policy, only the time range differs.
func NewEventStoreWithLimit[T ExportableEvent](
	cleanQueueInterval time.Duration, maxEvents int64, onDrop func(totalDropped int64),
) EventStore[T] {
	return NewEventStoreWithByteLimit[T](cleanQueueInterval, maxEvents, 0, onDrop)
}

// NewEventStoreWithByteLimit is [NewEventStoreWithLimit] with a hard limit on the size of what the store keeps, as
// the sizer (see [BatchProcessor.SetSizer]) measures it: an event that would take the events kept to more than
// maxBytes is dropped (the new one, as for the count) and counted, after the consumers that are behind gave up their
// oldest events as for the count. 0 means no byte limit. The limit holds for every event: one larger than maxBytes by
// itself is dropped and counted too, even by an empty store.
func NewEventStoreWithByteLimit[T ExportableEvent](
	cleanQueueInterval time.Duration, maxEvents, maxBytes int64, onDrop func(totalDropped int64),
) EventStore[T] {
	return newMemoryEventStore[T](cleanQueueInterval, maxEvents, maxBytes, onDrop)
}

func newMemoryEventStore[T ExportableEvent](
	cleanQueueInterval time.Duration, maxEvents, maxBytes int64, onDrop func(totalDropped int64),
) *memoryEventStore[T] {
	store := &memoryEventStore[T]{
		maxEvents:            maxEvents,
		maxBytes:             maxBytes,
		onDrop:               onDrop,
		events:               make([]EventStoreItem[T], 0),
		mutex:                sync.RWMutex{},
		lastOffset:           minOffset,
		stopPeriodicCleaning: make(chan struct{}),
		cleanQueueInterval:   cleanQueueInterval,
		consumers:            make(map[string]*consumer),
	}
	store.cleaner.Go(store.periodicCleanQueue)

	return store
}

// AddConsumer is adding a new consumer to the Event store.
// note that you can't add a consumer after the Event store has been started.
func (e *memoryEventStore[T]) AddConsumer(consumerID string) {
	e.registerConsumer(consumerID)
}

// registerConsumer registers a consumer and returns its handle for direct hot-path pending checks.
func (e *memoryEventStore[T]) registerConsumer(consumerID string) *consumer {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	cons := &consumer{Offset: e.lastOffset, offsetBytes: e.totalBytes, inFlight: minOffset}
	if prev, exists := e.consumers[consumerID]; exists {
		for i, item := range e.consumerList {
			if item == prev {
				e.consumerList[i] = cons

				break
			}
		}
	} else {
		e.consumerList = append(e.consumerList, cons)
	}

	e.consumers[consumerID] = cons

	return cons
}

// consumerPending returns a consumer's pending event count and pending byte count under one read lock.
func (e *memoryEventStore[T]) consumerPending(cons *consumer) (int64, int64) {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	return e.lastOffset - cons.Offset, e.totalBytes - cons.offsetBytes
}

// setConsumerOffsetLocked moves cons.Offset to newOffset while keeping cons.offsetBytes synchronized.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) setConsumerOffsetLocked(cons *consumer, newOffset int64) {
	cons.Offset = newOffset
	if newOffset == e.lastOffset {
		cons.offsetBytes = e.totalBytes

		return
	}

	start := e.firstAfter(newOffset)
	if start == len(e.events) {
		cons.offsetBytes = e.totalBytes

		return
	}

	cons.offsetBytes = e.events[start].Cum - int64(e.events[start].Size)
}

// SetConsumerLimit sets the maximum number of events that the consumer may have pending. When
// it is exceeded the consumer gives up its oldest pending events (they are counted as dropped), so
// that a lagging consumer with a small limit does not keep more events than it asked for because
// another consumer, with a larger limit, shares the store. 0 removes the limit.
func (e *memoryEventStore[T]) SetConsumerLimit(consumerID string, limit int64) {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	if c, ok := e.consumers[consumerID]; ok {
		c.limit = limit
	}
}

// ProcessPendingEvents is processing all the available item in the Event store for this consumer
// with the process events function in parameter,.
func (e *memoryEventStore[T]) ProcessPendingEvents(
	ctx context.Context, consumerID string, processEventsFunc func(context.Context, []T) error) error {
	e.mutex.RLock()
	currentConsumer, err := e.getConsumer(consumerID)
	e.mutex.RUnlock()

	if err != nil {
		return err
	}

	currentConsumer.mutex.Lock()
	defer currentConsumer.mutex.Unlock()

	// the events handed over are in flight until the call settles: the limit does not give them up meanwhile
	e.mutex.Lock()
	eventList := e.fetchPendingEvents(currentConsumer)

	if len(eventList.Events) == 0 {
		e.mutex.Unlock()

		return nil
	}

	currentConsumer.inFlight = eventList.NewOffset
	currentConsumer.pullsAll = true
	e.mutex.Unlock()

	processEventsFuncErr := processEventsFunc(ctx, eventList.Events)

	e.mutex.Lock()

	var (
		settleErr error
		dropped   int64
	)

	if processEventsFuncErr != nil {
		dropped = e.failedBatchLostLocked(currentConsumer, eventList.InitialOffset)
	} else {
		settleErr = e.updateConsumerOffset(currentConsumer, eventList.NewOffset)
	}

	currentConsumer.inFlight = minOffset
	currentConsumer.pullsAll = false
	dropped += e.enforceConsumerLimitsLocked()
	e.mutex.Unlock()

	e.countDropped(dropped)

	if processEventsFuncErr != nil {
		return processEventsFuncErr
	}

	return settleErr
}

// failedBatchLostLocked is the number of events of the batch that just failed that the consumer will not retry: when
// the limit moved the offset past the batch while it was out (it spares the events in flight, not the offset), the
// events after prevOffset up to the end of the batch are gone, and the caller counts them as dropped.
// WARNING: please call this function only in a function that has locked the mutex first.
func (*memoryEventStore[T]) failedBatchLostLocked(currentConsumer *consumer, prevOffset int64) int64 {
	return max(min(currentConsumer.Offset, currentConsumer.inFlight)-prevOffset, 0)
}

// GetTotalEventCount returns the total number of events in the store.
func (e *memoryEventStore[T]) GetTotalEventCount() int64 {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	return int64(len(e.events))
}

// GetPendingEventCount is returning the number items available in the Event store for this consumer.
func (e *memoryEventStore[T]) GetPendingEventCount(consumerID string) (int64, error) {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	consumer, err := e.getConsumer(consumerID)
	if err != nil {
		return 0, err
	}

	return e.lastOffset - consumer.Offset, nil
}

// Add is adding item of type T in the Event store.
// If the store has a limit and is full, the event is dropped and counted (see NewEventStoreWithLimit).
func (e *memoryEventStore[T]) Add(data T) {
	size, sized := 0, e.sizer != nil
	if sized {
		size = e.sizer(data)
	}

	e.mutex.Lock()
	dropped := e.admitLocked(data, size, sized)
	dropped += e.enforceConsumerLimitsLocked()
	e.mutex.Unlock()

	e.countDropped(dropped)
}

// AddAll adds several events with a single lock acquisition (see Add for the drop policy).
func (e *memoryEventStore[T]) AddAll(data []T) {
	var dropped int64

	sizes := e.sizesOf(data)

	e.mutex.Lock()
	for i, item := range data {
		size, sized := 0, sizes != nil
		if sized {
			size = sizes[i]
		}

		dropped += e.admitLocked(item, size, sized)
	}

	dropped += e.enforceConsumerLimitsLocked()
	e.mutex.Unlock()

	e.countDropped(dropped)
}

// admitLocked adds the event as AddAll does, or drops it when the store is full, and returns the number of drops.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) admitLocked(item T, size int, sized bool) int64 {
	var dropped int64

	// an event larger than the whole limit fits no store, whatever is given up: refuse it before any consumer loses
	// its backlog for it
	if e.maxBytes > 0 && e.sizer != nil && int64(size) > e.maxBytes {
		return 1
	}

	if e.maxEvents > 0 && int64(len(e.events)) >= e.maxEvents {
		// the events consumed by everybody but not cleaned yet do not count: release them first.
		e.cleanQueueLocked()
	}

	if e.maxEvents > 0 && int64(len(e.events)) >= e.maxEvents {
		// a consumer that is behind the others must not make the others lose events: it
		// gives up its oldest pending event instead (counted as a drop).
		dropped += e.evictLaggardsLocked()
		if int64(len(e.events)) >= e.maxEvents {
			return dropped + 1
		}
	}

	for e.overBytesLocked(size) {
		// the events consumed by everybody but not cleaned yet do not count: release them first.
		e.cleanQueueLocked()

		if !e.overBytesLocked(size) {
			break
		}

		// a consumer that is behind the others gives up its oldest pending event, as for the limit of the count, until
		// the new event fits; when none can give one up (all are at the same offset, or the oldest event is in a batch
		// being exported), the new event is dropped.
		before := len(e.events)
		dropped += e.evictLaggardsLocked()

		if len(e.events) >= before {
			return dropped + 1
		}
	}

	e.appendLocked(item, size, sized)

	return dropped
}

// heldBytesLocked is the size of the events in the store, the ones consumed and not cleaned yet included.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) heldBytesLocked() int64 {
	if len(e.events) == 0 {
		return 0
	}

	first := e.events[0]

	return e.events[len(e.events)-1].Cum - (first.Cum - int64(first.Size))
}

// overBytesLocked says whether an event of that size does not fit the byte limit of the store. The limit holds for
// every event: an event larger than the whole limit does not fit an empty store either, so it is dropped and counted
// (the same drop as an event that finds the store full).
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) overBytesLocked(size int) bool {
	if e.maxBytes <= 0 || e.sizer == nil {
		return false
	}

	return e.heldBytesLocked()+int64(size) > e.maxBytes
}

// countDropped adds the drops to the total and tells the owner of the store. The mutex is not held.
func (e *memoryEventStore[T]) countDropped(dropped int64) {
	if dropped > 0 {
		total := e.dropped.Add(dropped)
		if e.onDrop != nil {
			e.onDrop(total)
		}
	}
}

// sizesOf gives the size of each event, computed once here and kept with the event; nil without a sizer.
func (e *memoryEventStore[T]) sizesOf(data []T) []int {
	if e.sizer == nil {
		return nil
	}

	sizes := make([]int, len(data))
	for i, item := range data {
		sizes[i] = e.sizer(item)
	}

	return sizes
}

// appendLocked stores one event with the next offset and its size.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) appendLocked(item T, size int, sized bool) {
	e.lastOffset++

	entry := EventStoreItem[T]{Offset: e.lastOffset, Data: item}
	if sized {
		entry.Size = size
		e.totalBytes += int64(entry.Size)
		entry.Cum = e.totalBytes
	}

	e.events = append(e.events, entry)
}

// SetSizer makes the store keep the size of each event it is given, so that PendingBytes and
// ProcessPendingBatches can use it. Call it before the first event is added.
func (e *memoryEventStore[T]) SetSizer(sizer func(T) int) { e.sizer = sizer }

// HeldBytes is the size of the events the store holds, the ones consumed by everybody and not cleaned yet included: the
// size the byte limit of the store is measured on (0 without a sizer).
func (e *memoryEventStore[T]) HeldBytes() int64 {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	return e.heldBytesLocked()
}

// PendingBytes is the size of the events of the consumer that are not consumed yet.
func (e *memoryEventStore[T]) PendingBytes(consumerID string) int64 {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	currentConsumer, err := e.getConsumer(consumerID)
	if err != nil {
		return 0
	}

	return e.totalBytes - currentConsumer.offsetBytes
}

// ProcessPendingBatches is ProcessPendingEvents in batches of at most maxBytes (an event larger than that goes
// alone): the offset of the consumer moves forward after each batch that succeeds, so a batch that fails leaves
// the events before it consumed and the ones from it on pending. The context of every call carries the number
// of the flush (see FlushID).
func (e *memoryEventStore[T]) ProcessPendingBatches(
	ctx context.Context, consumerID string, maxBytes int64, processEventsFunc func(context.Context, []T) error,
) error {
	e.mutex.RLock()
	currentConsumer, err := e.getConsumer(consumerID)
	e.mutex.RUnlock()

	if err != nil {
		return err
	}

	currentConsumer.mutex.Lock()
	defer currentConsumer.mutex.Unlock()

	ctx = withFlushID(ctx, e.flushSeq.Add(1))

	defer func() {
		e.mutex.Lock()
		currentConsumer.inFlight = minOffset
		// the batch was spared by the limit while it was out: now that it is not, a consumer that went over its limit
		// meanwhile gives up its oldest events, without waiting for the next event to arrive
		dropped := e.enforceConsumerLimitsLocked()
		e.mutex.Unlock()

		e.countDropped(dropped)
	}()

	e.mutex.RLock()
	upTo := e.lastOffset
	e.mutex.RUnlock()

	// the events added while the batches go out wait for the next flush
	for {
		batch, prevOffset, last := e.nextBatch(currentConsumer, maxBytes, upTo)
		if len(batch) == 0 {
			return nil
		}

		processErr := processEventsFunc(ctx, batch)
		if processErr != nil {
			e.mutex.Lock()
			lost := e.failedBatchLostLocked(currentConsumer, prevOffset)
			// the batch is out of flight in the same locked block that counts what it lost: an Add in between
			// would move the offset past events that are neither counted dropped nor pending
			currentConsumer.inFlight = minOffset
			e.mutex.Unlock()

			e.countDropped(lost)

			return processErr
		}

		e.mutex.Lock()
		offsetErr := e.updateConsumerOffset(currentConsumer, last)
		currentConsumer.inFlight = minOffset
		e.mutex.Unlock()

		if offsetErr != nil {
			return offsetErr
		}
	}
}

// nextBatch reads, under the lock, the events after the current offset of the consumer (the limit of the consumer
// may have moved it since the last batch) up to maxBytes, and marks them in flight. It returns the events, the offset
// of the consumer before them and the offset of the last one.
func (e *memoryEventStore[T]) nextBatch(currentConsumer *consumer, maxBytes, upTo int64) ([]T, int64, int64) {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	start := e.firstAfter(currentConsumer.Offset)
	if start == len(e.events) || e.events[start].Offset > upTo {
		return nil, 0, 0
	}

	end, size := start+1, int64(e.events[start].Size)
	for end < len(e.events) && e.events[end].Offset <= upTo && size+int64(e.events[end].Size) <= maxBytes {
		size += int64(e.events[end].Size)
		end++
	}

	batch := make([]T, 0, end-start)
	for _, item := range e.events[start:end] {
		batch = append(batch, item.Data)
	}

	last := e.events[end-1].Offset
	currentConsumer.inFlight = last

	return batch, currentConsumer.Offset, last
}

// enforceConsumerLimitsLocked makes the consumers that have more pending events than their own
// limit skip their oldest ones. It returns the number of (consumer, event) deliveries given up.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) enforceConsumerLimitsLocked() int64 {
	var dropped int64

	for _, consumer := range e.consumerList {
		if consumer.limit <= 0 {
			continue
		}

		if excess := e.lastOffset - consumer.Offset - consumer.limit; excess > 0 {
			target := consumer.Offset + excess
			// the events of the batch being exported are delivered: they are not given up
			if floor := max(consumer.inFlight, consumer.Offset); target > floor {
				dropped += target - floor
				e.setConsumerOffsetLocked(consumer, target)
			}
		}
	}

	return dropped
}

// AddWhileRoom adds the events of the beginning of data that fit in the store, without dropping
// or evicting anything, and returns how many it added (0 when the store is full, or when a
// consumer is at its own limit). It lets a caller that may wait give a consumer the time to
// export what it has before deciding to drop (see AddAll for the drop policy).
func (e *memoryEventStore[T]) AddWhileRoom(data []T) int {
	if e.sizer == nil {
		e.mutex.Lock()
		defer e.mutex.Unlock()

		room := e.roomLocked(len(data))
		for _, d := range data[:max(room, 0)] {
			e.appendLocked(d, 0, false)
		}

		return max(room, 0)
	}

	// the sizes are computed outside of the lock, for the events that fit: a concurrent add may take part of the
	// room meanwhile, then fewer events are added (the caller asks again for the rest)
	e.mutex.Lock()
	room := e.roomLocked(len(data))
	e.mutex.Unlock()

	if room <= 0 {
		return 0
	}

	sizes := e.sizesOf(data[:room])

	e.mutex.Lock()
	defer e.mutex.Unlock()

	room = min(room, e.roomLocked(room))

	added := 0

	for i, item := range data[:max(room, 0)] {
		if e.overBytesLocked(sizes[i]) {
			e.cleanQueueLocked()

			if e.overBytesLocked(sizes[i]) {
				break
			}
		}

		e.appendLocked(item, sizes[i], true)

		added++
	}

	return added
}

// roomLocked is the number of events, at most want, that the store and its consumers have room for.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) roomLocked(want int) int {
	room := int64(want)

	if e.maxEvents > 0 && int64(len(e.events)) >= e.maxEvents {
		e.cleanQueueLocked()
	}

	if e.maxEvents > 0 {
		room = min(room, e.maxEvents-int64(len(e.events)))
	}

	for _, c := range e.consumerList {
		if c.limit > 0 {
			room = min(room, c.limit-(e.lastOffset-c.Offset))
		}
	}

	return int(room)
}

// evictLaggardsLocked is called when the store is full. If the consumers are not all at the same
// offset, the ones that are the furthest behind skip the oldest event of the store (it is not
// delivered to them), which lets the store release it and admit a new event for the consumers that
// keep up. It returns the number of (consumer, event) deliveries given up, 0 when all the consumers
// are at the same offset, or when the oldest event is in a batch being exported: then the new event is dropped.
// A store can therefore hold more than its limit while a batch is in flight (by that batch, at most maxBytes).
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) evictLaggardsLocked() int64 {
	if len(e.events) == 0 || len(e.consumerList) < 2 {
		return 0
	}

	lowest, highest := int64(math.MaxInt64), int64(math.MinInt64)
	for _, c := range e.consumerList {
		lowest = min(lowest, c.Offset)
		highest = max(highest, c.Offset)
	}

	if lowest == highest {
		return 0
	}

	oldest := e.events[0].Offset

	if !e.reclaimableLocked(oldest, lowest) {
		return 0
	}

	var evicted int64

	moved := false

	for _, laggard := range e.consumerList {
		// the oldest event of a batch that is being exported is not given up: it stays until the batch ends
		if laggard.Offset != lowest || laggard.Offset >= oldest {
			continue
		}

		switch {
		case oldest > laggard.inFlight:
			e.setConsumerOffsetLocked(laggard, oldest)

			evicted++
			moved = true
		case laggard.pullsAll:
			// the consumer exports all its backlog in one call: sparing it would pin the whole store behind a stuck
			// exporter. The event is not counted now: the call settles it (delivered, or counted when it fails).
			e.setConsumerOffsetLocked(laggard, oldest)

			moved = true
		}
	}

	if !moved {
		return 0
	}

	e.cleanQueueLocked()

	return evicted
}

// reclaimableLocked says whether the oldest event of the store can be released by moving the consumers behind it:
// every one of them must be at the lowest offset and able to give it up. If one can not (a sibling exports it in a
// batch), skipping it for the others would lose their delivery and free nothing.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) reclaimableLocked(oldest, lowest int64) bool {
	for _, laggard := range e.consumerList {
		if laggard.Offset < oldest && (laggard.Offset != lowest || oldest <= laggard.inFlight && !laggard.pullsAll) {
			return false
		}
	}

	return true
}

// DroppedEvents returns the number of events dropped because the store was full.
func (e *memoryEventStore[T]) DroppedEvents() int64 {
	return e.dropped.Load()
}

// fetchPendingEvents is returning all the available item in the Event store for this consumer.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) fetchPendingEvents(currentConsumer *consumer) *EventList[T] {
	// the offsets are strictly increasing: find the first pending event with a binary search.
	start := e.firstAfter(currentConsumer.Offset)

	events := make([]T, 0, len(e.events)-start)
	for _, event := range e.events[start:] {
		events = append(events, event.Data)
	}

	return &EventList[T]{
		Events:        events,
		InitialOffset: currentConsumer.Offset,
		NewOffset:     e.lastOffset,
	}
}

// getConsumer checks if the consumer exists and returns it.
func (e *memoryEventStore[T]) getConsumer(consumerID string) (*consumer, error) {
	currentConsumer, ok := e.consumers[consumerID]
	if !ok {
		return nil, fmt.Errorf("%w %s not found", errConsumerWithName, consumerID)
	}

	return currentConsumer, nil
}

// updateConsumerOffset updates the offset of the consumer to the new offset.
// WARNING: please call this function only in a function that has locked the mutex first.
func (e *memoryEventStore[T]) updateConsumerOffset(currentConsumer *consumer, offset int64) error {
	if offset > e.lastOffset {
		return fmt.Errorf("%w %d is greater than the last offset %d", errInvalidOffsetOffset,
			offset,
			e.lastOffset,
		)
	}
	// the offset may have been moved forward while the events were exported (see evictLaggardsLocked)
	if next := max(currentConsumer.Offset, offset); next != currentConsumer.Offset {
		e.setConsumerOffsetLocked(currentConsumer, next)
	}

	return nil
}

// purgeQueue removes all events that have been consumed by all consumers.
func (e *memoryEventStore[T]) purgeQueue() {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	e.cleanQueueLocked()
}

// CleanQueue releases the events that every consumer has already processed. It is also done
// periodically; calling it after a successful flush keeps the memory of a healthy store small.
func (e *memoryEventStore[T]) CleanQueue() {
	e.purgeQueue()
}

// cleanQueueLocked is purgeQueue for a caller that holds the mutex.
func (e *memoryEventStore[T]) cleanQueueLocked() {
	if len(e.events) == 0 {
		// nothing to remove
		return
	}
	// minOffset is also the offset of a consumer that has not consumed anything yet, so it can not be
	// used as the "not set" marker of the minimum.
	consumerMinOffset := int64(math.MaxInt64)
	for _, currentConsumer := range e.consumerList {
		consumerMinOffset = min(consumerMinOffset, currentConsumer.Offset)
	}

	if len(e.consumerList) == 0 {
		return
	}

	if consumerMinOffset <= minOffset {
		// nothing to remove
		return
	}

	i, found := slices.BinarySearchFunc(e.events, consumerMinOffset, func(item EventStoreItem[T], offset int64) int {
		return cmp.Compare(item.Offset, offset)
	})
	if !found {
		return
	}

	removed := i + 1
	remaining := len(e.events) - removed

	if remaining == 0 && cap(e.events) <= minRetainedCapacity {
		// everything is consumed: keep the array for the next events instead of walking forward in it
		clear(e.events)
		e.events = e.events[:0]

		return
	}

	// A plain reslice keeps the whole backing array (and the removed events it references)
	// alive, so we release the removed events and copy the rest in a right-sized array when
	// more than half of the array is waste.
	if cap(e.events) > 1024 && remaining < cap(e.events)/2 {
		kept := make([]EventStoreItem[T], remaining, max(remaining*eventStoreGrowth, minEventStoreCapacity))
		copy(kept, e.events[removed:])
		e.events = kept

		return
	}

	var zero EventStoreItem[T]
	for j := range removed {
		e.events[j] = zero
	}

	e.events = e.events[removed:]
}

// periodicCleanQueue periodically cleans the queue.
func (e *memoryEventStore[T]) periodicCleanQueue() {
	// Fixed-period queue purge on the ticker of pkgs/poller (no jitter, no backoff), first purge after one interval;
	// it ends when Stop closes stopPeriodicCleaning (the wake of the loop), and a panicking purge is logged and the
	// loop goes on.
	ticks, stopTicks := poller.NewTicker(e.cleanQueueInterval)
	defer stopTicks()

	cfg := &poller.Config{Ticks: ticks, Wake: e.stopPeriodicCleaning}

	//nolint:errcheck // poller loop runs until context cancellation
	_ = poller.Run(context.Background(), cfg, func(context.Context) error {
		select {
		case <-e.stopPeriodicCleaning:
			return poller.ErrStop
		default:
		}

		e.purgeQueue()

		return nil
	})
}

// Stop is closing the Event store and stop the periodic cleaning; it returns when that goroutine ended.
// It is safe to call it several times.
func (e *memoryEventStore[T]) Stop() {
	e.stopOnce.Do(func() {
		close(e.stopPeriodicCleaning)
	})

	e.cleaner.Wait()
}

// firstAfter returns the index of the first event whose offset is above offset, len(e.events) when there is none. The
// offsets are strictly increasing. The caller holds the mutex.
func (e *memoryEventStore[T]) firstAfter(offset int64) int {
	// no event ever compares equal, so the search returns the insertion point after offset
	start, _ := slices.BinarySearchFunc(e.events, offset, func(item EventStoreItem[T], offset int64) int {
		if item.Offset > offset {
			return 1
		}

		return -1
	})

	return start
}
