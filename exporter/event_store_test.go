package exporter_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	consumerOne = "consumer1"
	initEvent   = "init"
)

const defaultTestCleanQueueDuration = 100 * time.Millisecond

var (
	errBoom          = errors.New("boom")
	errAlwaysFailing = errors.New("always failing")
)

type droppedCounter interface{ DroppedEvents() int64 }

type failingExporter struct{ calls atomic.Int32 }

type queueCleaner interface{ CleanQueue() }

type consumerResult struct {
	count   int
	ordered bool
}

func Test_ConsumerNameInvalid(t *testing.T) {
	t.Parallel()

	t.Run(
		"GetPendingEventCount: should return an error if the consumer name is invalid",
		func(t *testing.T) {
			t.Parallel()

			eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
				defaultTestCleanQueueDuration,
			)

			eventStore.AddConsumer(consumerOne)
			defer eventStore.Stop()

			count, err := eventStore.GetPendingEventCount("wrong name")
			assert.Equal(t, int64(0), count)
			assert.EqualError(t, err, "consumer with name wrong name not found")
		},
	)
	t.Run(
		"ProcessPendingEvents: should return an error if the consumer name is invalid",
		func(t *testing.T) {
			t.Parallel()

			eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
				defaultTestCleanQueueDuration,
			)

			eventStore.AddConsumer(consumerOne)
			defer eventStore.Stop()

			err := eventStore.ProcessPendingEvents(
				context.Background(), "wrong name",
				func(_ context.Context, _ []testhelpers.ExportableMockEvent) error { return nil },
			)
			assert.EqualError(t, err, "consumer with name wrong name not found")
		},
	)
}

func Test_SingleConsumer(t *testing.T) {
	t.Parallel()

	consumerName := consumerOne
	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)

	eventStore.AddConsumer(consumerName)
	defer eventStore.Stop()

	//nolint:errcheck // error ignored; test checks state or metrics
	got, _ := eventStore.GetPendingEventCount(consumerName)
	assert.Equal(t, int64(0), got)
	assert.Equal(t, int64(0), eventStore.GetTotalEventCount())

	// start producer
	ctx, cancel := context.WithCancel(context.Background())
	go startEventProducer(ctx, eventStore, 100, false)

	requireEventuallyPendingCount(t, eventStore, consumerName, 100)
	cancel() // stop producing

	// Consume
	err := eventStore.ProcessPendingEvents(context.Background(), consumerName,
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 100)

			return nil
		})
	require.NoError(t, err)

	//nolint:errcheck // error ignored; test checks state or metrics
	got, _ = eventStore.GetPendingEventCount(consumerName)
	assert.Equal(t, int64(0), got)

	// restart producing
	ctx2 := t.Context()

	go startEventProducer(ctx2, eventStore, 91, false)

	requireEventuallyPendingCount(t, eventStore, consumerName, 91)

	err = eventStore.ProcessPendingEvents(context.Background(), consumerName,
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 91)

			return nil
		})
	require.NoError(t, err)

	requireEventuallyEmptyStore(t, eventStore)
}

func Test_MultipleConsumersSingleThread(t *testing.T) {
	t.Parallel()

	consumerNames := []string{consumerOne, "consumer2"}

	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)
	for _, name := range consumerNames {
		eventStore.AddConsumer(name)
	}

	defer eventStore.Stop()
	// start producer
	ctx, cancelProducer1 := context.WithCancel(context.Background())
	defer cancelProducer1()

	startEventProducer(ctx, eventStore, 1000, false)
	cancelProducer1()
	assert.Equal(t, int64(1000), eventStore.GetTotalEventCount())

	// Consume with Consumer1 only
	consumer1Size, err := eventStore.GetPendingEventCount(consumerNames[0])
	require.NoError(t, err)
	assert.Equal(t, int64(1000), consumer1Size)

	err = eventStore.ProcessPendingEvents(context.Background(), consumerNames[0],
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 1000)

			return nil
		})
	require.NoError(t, err)

	// Produce a second time
	ctx, cancelProducer2 := context.WithCancel(context.Background())
	defer cancelProducer2()

	startEventProducer(ctx, eventStore, 1000, false)
	cancelProducer2()

	// Check queue size
	assert.Equal(t, int64(2000), eventStore.GetTotalEventCount())
	consumer1Size, err = eventStore.GetPendingEventCount(consumerNames[0])
	require.NoError(t, err)
	assert.Equal(t, int64(1000), consumer1Size)

	consumer2Size, err := eventStore.GetPendingEventCount(consumerNames[1])
	require.NoError(t, err)
	assert.Equal(t, int64(2000), consumer2Size)

	// Consumer with Consumer1 and Consumer2
	err = eventStore.ProcessPendingEvents(context.Background(), consumerNames[0],
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 1000)

			return nil
		})
	require.NoError(t, err)

	err = eventStore.ProcessPendingEvents(context.Background(), consumerNames[1],
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 2000)

			return nil
		})
	require.NoError(t, err)

	// Check garbage collector
	requireEventuallyEmptyStore(t, eventStore)
}

func Test_MultipleConsumersMultipleGORoutines(t *testing.T) {
	t.Parallel()

	consumerNames := []string{consumerOne, "consumer2"}

	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)
	for _, name := range consumerNames {
		eventStore.AddConsumer(name)
	}

	defer eventStore.Stop()
	// start producer
	ctx := t.Context()

	go startEventProducer(ctx, eventStore, 100000, true)

	// wait for the producer to have produced events (the timeout only bounds a failure)
	require.Eventually(t, func() bool {
		pending, err := eventStore.GetPendingEventCount(consumerNames[0])

		return err == nil && pending > 0
	}, 10*time.Second, time.Millisecond, "the producer produced no event")

	wg := &sync.WaitGroup{}

	var countersMu sync.Mutex

	consumeFunc := func(
		eventStore exporter.EventStore[testhelpers.ExportableMockEvent],
		consumerName string,
		eventCounters *map[string]int,
	) {
		defer wg.Done()

		err := eventStore.ProcessPendingEvents(context.Background(), consumerName,
			func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
				assert.NotEmpty(t, events)

				return nil
			})
		//nolint:testifylint // runs off the test goroutine; require is forbidden here
		assert.NoError(t, err)

		// the producer has to produce new events before the second call (this runs off the test goroutine)
		assert.Eventually(t, func() bool {
			pending, pendingErr := eventStore.GetPendingEventCount(consumerName)

			return pendingErr == nil && pending > 0
		}, 10*time.Second, time.Millisecond, "the producer produced no new event")

		err = eventStore.ProcessPendingEvents(context.Background(), consumerName,
			func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
				if eventCounters != nil {
					countersMu.Lock()
					(*eventCounters)[consumerName] = len(events)
					countersMu.Unlock()
				}

				return nil
			})
		assert.NoError(t, err)
	}

	wg.Add(2)

	eventCounters := map[string]int{}
	go consumeFunc(eventStore, consumerNames[0], &eventCounters)
	go consumeFunc(eventStore, consumerNames[1], &eventCounters)

	wg.Wait()

	assert.Positive(t, eventCounters[consumerNames[0]])
	assert.Positive(t, eventCounters[consumerNames[1]])
}

func Test_ProcessPendingEventInError(t *testing.T) {
	t.Parallel()

	consumerName := consumerOne
	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)

	eventStore.AddConsumer(consumerName)
	defer eventStore.Stop()
	// start producer
	startEventProducer(context.TODO(), eventStore, 1000, false)
	assert.Equal(t, int64(1000), eventStore.GetTotalEventCount())

	consumer1Size, err := eventStore.GetPendingEventCount(consumerName)
	assert.Equal(t, 1000, int(consumer1Size))
	require.NoError(t, err)

	// process is in error, so we are not able to update the offset
	err = eventStore.ProcessPendingEvents(
		context.Background(), consumerName,
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 1000)

			return errError
		},
	)
	require.Error(t, err)

	// We still have the same number of items waiting for next process
	consumer1Size, err = eventStore.GetPendingEventCount(consumerName)
	assert.Equal(t, 1000, int(consumer1Size))
	require.NoError(t, err)

	// process is not in error anymore
	err = eventStore.ProcessPendingEvents(
		context.Background(), consumerName,
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 1000)

			return nil
		},
	)
	require.NoError(t, err)

	// we have consumed all the items
	consumer1Size, err = eventStore.GetPendingEventCount(consumerName)
	assert.Equal(t, 0, int(consumer1Size))
	assert.NoError(t, err)
}

func Test_WaitForEmptyClean(t *testing.T) {
	t.Parallel()

	consumerNames := []string{consumerOne}

	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)
	for _, name := range consumerNames {
		eventStore.AddConsumer(name)
	}

	defer eventStore.Stop()

	// start producer
	ctx := context.Background()
	startEventProducer(ctx, eventStore, 100, false)
	err := eventStore.ProcessPendingEvents(
		context.Background(), consumerNames[0],
		func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
			assert.Len(t, events, 100)

			return nil
		},
	)
	require.NoError(t, err)
	assert.Positive(t, eventStore.GetTotalEventCount())
	requireEventuallyEmptyStore(t, eventStore)
}

func Test_ProcessPendingEvents_DoesNotBlockAdd(t *testing.T) {
	t.Parallel()

	consumerName := consumerOne
	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)

	eventStore.AddConsumer(consumerName)
	defer eventStore.Stop()

	for range 10 {
		eventStore.Add(testhelpers.NewExportableMockEvent(initEvent))
	}

	processingStarted := make(chan struct{})
	release := make(chan struct{})
	processingDone := make(chan struct{})

	var processedBatch []string

	go func() {
		//nolint:errcheck // error ignored; test checks state or metrics
		_ = eventStore.ProcessPendingEvents(context.Background(), consumerName,
			func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
				for _, e := range events {
					processedBatch = append(processedBatch, e.GetUserKey())
				}

				close(processingStarted)
				<-release

				return nil
			})

		close(processingDone)
	}()

	<-processingStarted

	// the exporter is still running: Add must not wait for it
	addDone := make(chan struct{})

	go func() {
		eventStore.Add(testhelpers.NewExportableMockEvent("during-export"))
		close(addDone)
	}()

	select {
	case <-addDone:
	case <-time.After(10 * time.Second): // only bounds a failure, the exporter is blocked until release
		require.Fail(t, "Add() was blocked while ProcessPendingEvents was running a slow exporter")
	}

	close(release)
	<-processingDone

	// the exporter got the 10 events that were pending when it started, the one added meanwhile still is
	assert.Equal(t, []string{initEvent, initEvent, initEvent, initEvent, initEvent, initEvent, initEvent, initEvent,
		initEvent, initEvent},
		processedBatch)

	pending, err := eventStore.GetPendingEventCount(consumerName)
	require.NoError(t, err)
	assert.Equal(t, int64(1), pending)
}

func Test_ProcessPendingEvents_QueuedSameConsumerCallDoesNotBlockAdd(t *testing.T) {
	t.Parallel()

	consumerName := consumerOne
	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)

	eventStore.AddConsumer(consumerName)
	defer eventStore.Stop()

	for range 10 {
		eventStore.Add(testhelpers.NewExportableMockEvent(initEvent))
	}

	processingStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondCallStarted := make(chan struct{})

	var (
		wg         sync.WaitGroup
		batchesMu  sync.Mutex
		batchSizes []int
	)

	wg.Go(func() {
		assert.NoError(t, eventStore.ProcessPendingEvents(context.Background(), consumerName,
			func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
				batchesMu.Lock()

				batchSizes = append(batchSizes, len(events))
				batchesMu.Unlock()

				select {
				case <-processingStarted:
				default:
					close(processingStarted)
				}

				<-releaseFirst

				return nil
			},
		))
	})

	<-processingStarted

	wg.Go(func() {
		close(secondCallStarted)
		assert.NoError(t, eventStore.ProcessPendingEvents(context.Background(), consumerName,
			func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
				batchesMu.Lock()

				batchSizes = append(batchSizes, len(events))
				batchesMu.Unlock()

				select {
				case <-processingStarted:
				default:
					close(processingStarted)
				}

				<-releaseFirst

				return nil
			},
		))
	})

	<-secondCallStarted
	//idioms:allow nosleep: lets second goroutine enter ProcessPendingEvents wait before Add
	time.Sleep(20 * time.Millisecond)

	addDone := make(chan struct{})

	go func() {
		eventStore.Add(testhelpers.NewExportableMockEvent("during-queued-flush"))
		close(addDone)
	}()

	select {
	case <-addDone:
	case <-time.After(10 * time.Second): // only bounds a failure, the first call is blocked until releaseFirst
		require.Fail(t, "Add() was blocked while a same-consumer ProcessPendingEvents call was queued")
	}

	close(releaseFirst)
	wg.Wait()

	// the first call took the 10 events that were pending, the queued one runs after it and takes the one
	// added while it waited
	batchesMu.Lock()
	defer batchesMu.Unlock()

	assert.Equal(t, []int{10, 1}, batchSizes)

	pending, err := eventStore.GetPendingEventCount(consumerName)
	require.NoError(t, err)
	assert.Equal(t, int64(0), pending)
}

func Test_ProcessPendingEvents_SameConsumerConcurrentCallsDoNotDuplicate(t *testing.T) {
	t.Parallel()

	consumerName := consumerOne
	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)

	eventStore.AddConsumer(consumerName)
	defer eventStore.Stop()

	for range 10 {
		eventStore.Add(testhelpers.NewExportableMockEvent(initEvent))
	}

	var (
		callbackMu  sync.Mutex
		batchSizes  []int
		startedOnce sync.Once
		started     = make(chan struct{})
		release     = make(chan struct{})
		wg          sync.WaitGroup
	)

	processFunc := func(ctx context.Context, events []testhelpers.ExportableMockEvent) error {
		callbackMu.Lock()

		batchSizes = append(batchSizes, len(events))
		callbackMu.Unlock()
		startedOnce.Do(func() { close(started) })
		<-release

		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("context: %w", err)
		}

		return nil
	}

	wg.Go(func() {
		assert.NoError(t, eventStore.ProcessPendingEvents(context.Background(), consumerName, processFunc))
	})

	<-started

	wg.Go(func() {
		assert.NoError(t, eventStore.ProcessPendingEvents(context.Background(), consumerName, processFunc))
	})

	close(release)
	wg.Wait()

	callbackMu.Lock()
	defer callbackMu.Unlock()

	assert.Equal(t, []int{10}, batchSizes)

	count, err := eventStore.GetPendingEventCount(consumerName)
	require.NoError(t, err)
	assert.Equal(t, int64(0), count)
}

func Test_ProcessPendingEvents_EmptyBatchSkipsCallback(t *testing.T) {
	t.Parallel()

	consumerName := consumerOne
	eventStore := exporter.NewEventStore[testhelpers.ExportableMockEvent](
		defaultTestCleanQueueDuration,
	)

	eventStore.AddConsumer(consumerName)
	defer eventStore.Stop()

	callbackCalled := false
	err := eventStore.ProcessPendingEvents(
		context.Background(), consumerName,
		func(_ context.Context, _ []testhelpers.ExportableMockEvent) error {
			callbackCalled = true

			return nil
		},
	)

	require.NoError(t, err)
	assert.False(t, callbackCalled)
}

// requireEventuallyPendingCount waits until the producer goroutine has pushed the expected
// number of events. Sleeping for a fixed duration instead makes the test depend on the producer
// being scheduled promptly, which is not guaranteed on a loaded CI runner.
func requireEventuallyPendingCount(
	t *testing.T,
	eventStore exporter.EventStore[testhelpers.ExportableMockEvent],
	consumerName string,
	want int64,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		got, err := eventStore.GetPendingEventCount(consumerName)

		return err == nil && got == want
	}, 10*time.Second, 10*time.Millisecond,
		"consumer %q never reached %d pending events", consumerName, want)
}

// requireEventuallyEmptyStore waits for the periodic clean queue goroutine to drop the events
// consumed by everybody. It runs on a ticker, so a fixed sleep of one or two intervals has no
// margin left once the runner stalls.
func requireEventuallyEmptyStore(
	t *testing.T,
	eventStore exporter.EventStore[testhelpers.ExportableMockEvent],
) {
	t.Helper()
	require.Eventually(t, func() bool {
		return eventStore.GetTotalEventCount() == int64(0)
	}, 10*time.Second, 10*time.Millisecond,
		"the periodic clean queue never removed the consumed events")
}

func startEventProducer(
	ctx context.Context,
	eventStore exporter.EventStore[testhelpers.ExportableMockEvent],
	produceMax int,
	randomizeProducingTime bool,
) {
	for range produceMax {
		select {
		case <-ctx.Done():
			return
		default:
			if randomizeProducingTime {
				randomNumber := rand.Intn(10) + 1

				err := ctxwait.Sleep(ctx, time.Duration(randomNumber)*time.Millisecond)
				if err != nil {
					return
				}
			}

			eventStore.Add(testhelpers.NewExportableMockEvent("Hello"))
		}
	}
}

// TestEventStore_ProcessPendingBatchesLimitDuringExport: events that arrive while a batch is exported push the consumer
// over its limit. What the consumer gave up is not sent afterwards, and what was in flight is not counted dropped:
// every event is delivered once or counted dropped once.
func TestEventStore_ProcessPendingBatchesLimitDuringExport(t *testing.T) {
	t.Parallel()

	const eventSize = 10

	tests := []struct {
		name          string
		wantDelivered []string
		limit         int64
		maxBytes      int64
		initial       int
		during        int
		wantDropped   int64
		wantPending   int64
	}{
		{
			name: "limit crossed during the first batch", limit: 4, maxBytes: 2 * eventSize, initial: 4, during: 4,
			wantDelivered: []string{"a0", "a1"}, wantDropped: 2, wantPending: 4,
		},
		{
			name: "limit not crossed", limit: 4, maxBytes: 2 * eventSize, initial: 4, during: 0,
			wantDelivered: []string{"a0", "a1", "a2", "a3"}, wantDropped: 0,
		},
		{
			name: "far over the limit", limit: 4, maxBytes: 2 * eventSize, initial: 4, during: 10,
			wantDelivered: []string{"a0", "a1"}, wantDropped: 8, wantPending: 4,
		},
		{
			name: "one big batch is all in flight", limit: 4, maxBytes: 100 * eventSize, initial: 4, during: 4,
			wantDelivered: []string{"a0", "a1", "a2", "a3"}, wantDropped: 0, wantPending: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := exporter.NewEventStoreWithLimit[*exporter.FeatureEvent](time.Hour, 0, nil)
			t.Cleanup(store.Stop)

			configurable, ok := store.(interface {
				SetSizer(func(*exporter.FeatureEvent) int)
				SetConsumerLimit(consumerID string, limit int64)
				ProcessPendingBatches(
					ctx context.Context, consumerID string, maxBytes int64,
					process func(context.Context, []*exporter.FeatureEvent) error,
				) error
			})
			require.True(t, ok)

			configurable.SetSizer(func(*exporter.FeatureEvent) int { return eventSize })
			store.AddConsumer("c")
			configurable.SetConsumerLimit("c", tt.limit)

			for i := range tt.initial {
				store.Add(bytesEvent(fmt.Sprintf("a%d", i)))
			}

			var delivered []string

			during := false
			err := configurable.ProcessPendingBatches(
				context.Background(), "c", tt.maxBytes, func(_ context.Context, batch []*exporter.FeatureEvent) error {
					for _, event := range batch {
						delivered = append(delivered, event.Key)
					}

					if !during {
						during = true

						for i := range tt.during {
							store.Add(bytesEvent(fmt.Sprintf("d%d", i)))
						}
					}

					return nil
				},
			)
			require.NoError(t, err)

			counter, isCounter := store.(droppedCounter)
			require.True(t, isCounter)

			dropped := counter.DroppedEvents()
			pending, pendingErr := store.GetPendingEventCount("c")
			require.NoError(t, pendingErr)

			assert.Equal(t, tt.wantDelivered, delivered)
			assert.Equal(t, tt.wantDropped, dropped)
			assert.Equal(t, tt.wantPending, pending)
			assert.Equal(
				t, int64(tt.initial+tt.during), int64(len(delivered))+dropped+pending,
				"every event is delivered, dropped or still pending, once",
			)
		})
	}
}

// processLaggingBatch lets the consumer "lagging" export its batch: the events it got are returned. The event
// during, when set, is added to the store while the batch is in flight; with fail the batch fails.
func processLaggingBatch(
	batches batchProcessor, store exporter.EventStore[*exporter.FeatureEvent], fail bool, during *exporter.FeatureEvent,
) ([]string, error) {
	var got []string

	err := batches.ProcessPendingBatches(
		context.Background(), "lagging", 1<<20, func(_ context.Context, batch []*exporter.FeatureEvent) error {
			for _, event := range batch {
				got = append(got, event.Key)
			}

			if during != nil {
				store.Add(during)
			}

			if fail {
				return assert.AnError
			}

			return nil
		},
	)
	if err != nil {
		return got, fmt.Errorf("process pending batches: %w", err)
	}

	return got, nil
}

// TestEventStore_LaggardEvictionSparesTheBatchInFlight: a full store does not make the consumer that is furthest behind
// give up an event of the batch it is exporting. The new event is dropped (counted once) instead, and when the batch
// fails its events are still in the store and go out on the next flush.
func TestEventStore_LaggardEvictionSparesTheBatchInFlight(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		wantFirst       []string
		wantRetry       []string
		wantLater       []string
		failFirst       bool
		wantFirstFailed bool
		wantDropped     int64
	}{
		{
			name: "the batch succeeds", wantFirst: []string{"a1", "a2", "a3", "a4"}, wantLater: []string{"a6"},
			wantDropped: 1,
		},
		{
			name: "the batch fails", failFirst: true, wantFirstFailed: true,
			wantFirst: []string{"a1", "a2", "a3", "a4"},
			wantRetry: []string{"a1", "a2", "a3", "a4"}, wantLater: []string{"a6"}, wantDropped: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := exporter.NewEventStoreWithLimit[*exporter.FeatureEvent](time.Hour, 4, nil)
			t.Cleanup(store.Stop)

			batches, ok := store.(batchProcessor)
			require.True(t, ok)

			store.AddConsumer("lagging")
			store.AddConsumer("healthy")

			for i := 1; i <= 4; i++ {
				store.Add(bytesEvent(fmt.Sprintf("a%d", i)))
			}

			consumeAll := func(context.Context, []*exporter.FeatureEvent) error { return nil }

			// the healthy consumer is up to date, the lagging one exports its batch while a new event arrives
			require.NoError(t, store.ProcessPendingEvents(context.Background(), "healthy", consumeAll))

			run := func(fail bool, during *exporter.FeatureEvent) ([]string, error) {
				return processLaggingBatch(batches, store, fail, during)
			}

			first, err := run(tt.failFirst, bytesEvent("a5"))
			assert.Equal(t, tt.wantFirstFailed, err != nil)
			assert.Equal(t, tt.wantFirst, first)

			if tt.failFirst {
				retry, retryErr := run(false, nil)
				require.NoError(t, retryErr)
				assert.Equal(t, tt.wantRetry, retry, "the events of the failed batch were not given up")
			}

			require.NoError(t, store.ProcessPendingEvents(context.Background(), "healthy", consumeAll))

			// the store is not full for ever: the next event is admitted
			store.Add(bytesEvent("a6"))

			later, laterErr := run(false, nil)
			require.NoError(t, laterErr)
			assert.Equal(t, tt.wantLater, later)

			counter, isCounter := store.(droppedCounter)
			require.True(t, isCounter)
			assert.Equal(t, tt.wantDropped, counter.DroppedEvents(), "the new event was dropped once, nothing else")
		})
	}
}

// TestEventStore_ProcessPendingBatchesFailedFlushEnforcesLimit: the events that arrived while a batch was out, and that
// the limit spared because the batch was in flight, make the consumer exceed its limit when the batch fails: it gives
// up its oldest events (the failed batch) at once, not at the next event, and keeps the newer ones. The consumer then
// holds its limit, and what it gave up is counted dropped once.
func TestEventStore_ProcessPendingBatchesFailedFlushEnforcesLimit(t *testing.T) {
	t.Parallel()

	const limit = 4

	store := exporter.NewEventStoreWithLimit[*exporter.FeatureEvent](time.Hour, 0, nil)
	t.Cleanup(store.Stop)

	configurable, ok := store.(interface {
		SetConsumerLimit(consumerID string, limit int64)
		ProcessPendingBatches(
			ctx context.Context, consumerID string, maxBytes int64,
			process func(context.Context, []*exporter.FeatureEvent) error,
		) error
	})
	require.True(t, ok)

	store.AddConsumer("c")
	configurable.SetConsumerLimit("c", limit)

	for i := range limit {
		store.Add(bytesEvent(fmt.Sprintf("a%d", i)))
	}

	err := configurable.ProcessPendingBatches(
		context.Background(), "c", 0, func(context.Context, []*exporter.FeatureEvent) error {
			for i := range limit {
				store.Add(bytesEvent(fmt.Sprintf("d%d", i)))
			}

			return errBoom
		},
	)
	require.ErrorIs(t, err, errBoom)

	counter, isCounter := store.(droppedCounter)
	require.True(t, isCounter)

	pending, pendingErr := store.GetPendingEventCount("c")
	require.NoError(t, pendingErr)

	assert.EqualValues(t, limit, pending, "the consumer holds its limit once the batch is no longer in flight")
	assert.EqualValues(t, limit, counter.DroppedEvents(), "the events it gave up are counted once")

	// the consumer gives up its oldest pending events (SetConsumerLimit): the failed batch, not the newer events
	var retried []string

	retryErr := configurable.ProcessPendingBatches(
		context.Background(), "c", 0, func(_ context.Context, batch []*exporter.FeatureEvent) error {
			for _, event := range batch {
				retried = append(retried, event.Key)
			}

			return nil
		},
	)
	require.NoError(t, retryErr)
	assert.Equal(t, []string{"d0", "d1", "d2", "d3"}, retried)
	requireAccounted(t, store, "c", 2*limit, int64(len(retried)))
}

// consumeAndKeys consumes everything for the consumer "c" with the given process error, checks the error
// against wantErr and returns the keys that were exported, in order.
func consumeAndKeys(
	t *testing.T, store exporter.EventStore[testhelpers.ExportableMockEvent], consumeErr error, wantErr string,
) []string {
	t.Helper()

	var out []testhelpers.ExportableMockEvent

	err := store.ProcessPendingEvents(context.Background(), "c", process(&out, consumeErr))
	if wantErr != "" {
		require.EqualError(t, err, wantErr)
	} else {
		require.NoError(t, err)
	}

	return slices.Collect(func(yield func(string) bool) {
		for _, e := range out {
			if !yield(e.GetKey()) {
				return
			}
		}
	})
}

// process returns a consumer function that appends what it is given to out, or fails with err.
func process(
	out *[]testhelpers.ExportableMockEvent,
	err error,
) func(context.Context, []testhelpers.ExportableMockEvent) error {
	return func(_ context.Context, events []testhelpers.ExportableMockEvent) error {
		if err != nil {
			return err
		}

		*out = append(*out, events...)

		return nil
	}
}

func Test_EventStoreWithLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		consumeErr     error
		name           string
		wantConsumeErr string
		wantOut        []string // events exported by the (successful) consume, in order
		// steps are executed in order against a store limited to limit events
		limit       int64
		adds        int
		addsAfter   int
		wantStored  int64
		wantDropped int64
		consume     bool // consume everything after the adds
	}{
		{name: "no limit keeps everything", limit: 0, adds: 50, wantStored: 50},
		{name: "under the limit", limit: 10, adds: 10, wantStored: 10},
		{name: "over the limit drops the newest", limit: 10, adds: 25, wantStored: 10, wantDropped: 15},
		{
			name: "failing consumer never grows the store", limit: 10, adds: 25,
			consume: true, consumeErr: errBoom, addsAfter: 25, wantStored: 10, wantDropped: 40,
			wantConsumeErr: "boom",
		},
		{
			name: "consumed events free room", limit: 10, adds: 10, consume: true, addsAfter: 10,
			wantStored: 10, wantDropped: 0,
			wantOut: []string{"e0", "e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8", "e9"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				onDropTotal int64
				mu          sync.Mutex
			)

			store := exporter.NewEventStoreWithLimit[testhelpers.ExportableMockEvent](
				time.Hour, tt.limit, func(total int64) { mu.Lock(); onDropTotal = total; mu.Unlock() })
			defer store.Stop()

			store.AddConsumer("c")

			for i := range tt.adds {
				store.Add(testhelpers.NewExportableMockEvent(fmt.Sprintf("e%d", i)))
			}

			var gotOut []string
			if tt.consume {
				gotOut = consumeAndKeys(t, store, tt.consumeErr, tt.wantConsumeErr)
			}

			assert.Equal(t, tt.wantOut, gotOut)

			for i := range tt.addsAfter {
				store.Add(testhelpers.NewExportableMockEvent(fmt.Sprintf("a%d", i)))
			}

			assert.Equal(t, tt.wantStored, store.GetTotalEventCount())
			dc, ok := store.(droppedCounter)
			require.True(t, ok)
			assert.Equal(t, tt.wantDropped, dc.DroppedEvents())
			mu.Lock()
			assert.Equal(t, tt.wantDropped, onDropTotal)
			mu.Unlock()
		})
	}
}

// the events that are kept are the oldest ones and are delivered in order, once.
func Test_EventStoreWithLimit_KeepsOldestInOrder(t *testing.T) {
	t.Parallel()

	store := exporter.NewEventStoreWithLimit[testhelpers.ExportableMockEvent](time.Hour, 3, nil)
	defer store.Stop()

	store.AddConsumer("c")

	for i := range 6 {
		store.Add(testhelpers.NewExportableMockEvent(fmt.Sprintf("e%d", i)))
	}

	var got []string

	require.NoError(
		t,
		store.ProcessPendingEvents(
			context.Background(),
			"c",
			func(_ context.Context, ev []testhelpers.ExportableMockEvent) error {
				for _, e := range ev {
					got = append(got, e.GetKey())
				}

				return nil
			},
		),
	)
	assert.Equal(t, []string{"e0", "e1", "e2"}, got)
}

func Test_EventStoreWithLimit_ConcurrentAddsStayBounded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		limit       int64
		workers     int
		perW        int
		wantStored  int64
		wantDropped int64
	}{
		{name: "small limit", limit: 100, workers: 8, perW: 2000, wantStored: 100, wantDropped: 15900},
		{name: "limit above the volume", limit: 100000, workers: 4, perW: 1000, wantStored: 4000, wantDropped: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := exporter.NewEventStoreWithLimit[testhelpers.ExportableMockEvent](time.Hour, tt.limit, nil)
			defer store.Stop()

			store.AddConsumer("c")

			var wg sync.WaitGroup
			for range tt.workers {
				wg.Go(func() {
					for range tt.perW {
						store.Add(testhelpers.NewExportableMockEvent("e"))
						assert.LessOrEqual(t, store.GetTotalEventCount(), tt.limit)
					}
				})
			}

			wg.Wait()
			assert.Equal(t, tt.wantStored, store.GetTotalEventCount())
			dc, ok := store.(droppedCounter)
			require.True(t, ok)
			assert.Equal(t, tt.wantDropped, dc.DroppedEvents())
		})
	}
}

// a consumer that always fails must neither grow the store, nor be called on every event.
func Test_Manager_FailingExporterIsBounded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		maxMem  int64
		maxQ    int64
		wantCap int64
		// wantCalls is one: the first flush fails and the clock of the test never moves, so the pause never ends.
		wantCalls int32
	}{
		{name: "default limit is 4x MaxEventInMemory", maxMem: 20000, wantCap: 80000, wantCalls: 1},
		{name: "default limit has a floor", maxMem: 10, wantCap: 50000, wantCalls: 1},
		{name: "explicit limit", maxMem: 10, maxQ: 25, wantCap: 25, wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &failingExporter{}
			clk := &stepClock{at: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}

			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
				Exporter: exp, FlushInterval: time.Hour, MaxEventInMemory: tt.maxMem, MaxQueuedEvents: tt.maxQ,
				Now:             clk.now,
				MaxBytes:        0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, time.Hour, nil)
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = mgr.Stop(context.Background()) }()

			const totalEvents = 100000
			for range totalEvents {
				mgr.AddEvent(&exporter.FeatureEvent{
					Key:          "k",
					Kind:         "",
					ContextKind:  "",
					UserKey:      "",
					CreationDate: 0,
					Variation:    "",
					Value:        nil,
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				})
			}

			assert.Equal(t, int64(totalEvents)-tt.wantCap, mgr.DroppedEvents())
			// Without backoff the exporter would have been called for every event above the threshold.
			assert.Equal(t, tt.wantCalls, exp.calls.Load())
		})
	}
}

func (*failingExporter) IsBulk() bool { return true }

func (f *failingExporter) Export(context.Context, []exporter.ExportableEvent) error {
	f.calls.Add(1)

	return errAlwaysFailing
}

// events are only released once every consumer has processed them, even when one of the
// consumers has not consumed anything yet (its offset is then the initial offset).
func Test_EventStore_CleanQueueWaitsForAllConsumers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		consumeBoth  bool
		wantAfterGet int64
	}{
		{name: "one consumer behind keeps the events", consumeBoth: false, wantAfterGet: 5},
		{name: "all consumers done releases the events", consumeBoth: true, wantAfterGet: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := exporter.NewEventStore[testhelpers.ExportableMockEvent](time.Hour)
			defer store.Stop()

			store.AddConsumer("a")
			store.AddConsumer("b")

			for range 5 {
				store.Add(testhelpers.NewExportableMockEvent("e"))
			}

			noop := func(context.Context, []testhelpers.ExportableMockEvent) error { return nil }
			require.NoError(t, store.ProcessPendingEvents(context.Background(), "a", noop))

			if tt.consumeBoth {
				require.NoError(t, store.ProcessPendingEvents(context.Background(), "b", noop))
			}

			qc, ok := store.(queueCleaner)
			require.True(t, ok)
			qc.CleanQueue()
			assert.Equal(t, tt.wantAfterGet, store.GetTotalEventCount())
		})
	}
}

// Sixteen producers and four consumers on one sized, limited store: every event is delivered to every consumer once and
// in order per producer, and the race detector sees no race between Add, AddAll, AddWhileRoom and the consumers.
func TestEventStore_ConcurrentProducersAndConsumers(t *testing.T) {
	t.Parallel()

	const (
		producers = 16
		consumers = 4
		perWorker = 200
	)

	store := exporter.NewEventStoreWithLimit[*exporter.FeatureEvent](time.Hour, 0, nil)
	store.SetSizer(func(event *exporter.FeatureEvent) int { return exporter.EventSize(event) })

	var (
		produced sync.WaitGroup
		consumed sync.WaitGroup
		done     atomic.Bool
	)

	results := make([]consumerResult, consumers)

	for i := range results {
		name := fmt.Sprint("consumer-", i)
		store.AddConsumer(name)

		consumed.Go(func() { results[i] = drain(store, name, &done) })
	}

	for producer := range producers {
		produced.Go(func() { produce(store, producer, perWorker) })
	}

	produced.Wait()
	done.Store(true)
	consumed.Wait()

	for _, result := range results {
		assert.Equal(t, producers*perWorker, result.count, "every event reaches every consumer once")
		assert.True(t, result.ordered, "the events of one producer keep their order")
	}

	assert.Zero(t, store.DroppedEvents())
}

// produce adds the events of one producer, through each way of adding.
func produce(store exporter.EventStore[*exporter.FeatureEvent], producer, count int) {
	for i := range count {
		event := &exporter.FeatureEvent{
			Kind: "feature", ContextKind: "", UserKey: "", CreationDate: 0, Key: fmt.Sprintf("%d-%d", producer, i),
			Variation: "", Value: nil, Default: false, Version: "", Source: "", Metadata: nil,
		}

		switch i % 3 {
		case 0:
			store.Add(event)
		case 1:
			store.AddAll([]*exporter.FeatureEvent{event})
		default:
			for store.AddWhileRoom([]*exporter.FeatureEvent{event}) == 0 {
				runtime.Gosched()
			}
		}
	}
}

// drain consumes the events of the store until done is set and nothing is left.
func drain(store exporter.EventStore[*exporter.FeatureEvent], name string, done *atomic.Bool) consumerResult {
	result := consumerResult{count: 0, ordered: true}
	next := map[int]int{}

	for {
		stop := done.Load()
		got := 0

		err := store.ProcessPendingEvents(
			context.Background(), name, func(_ context.Context, events []*exporter.FeatureEvent) error {
				for _, event := range events {
					var producer, index int

					_, scanErr := fmt.Sscanf(event.Key, "%d-%d", &producer, &index)
					result.ordered = result.ordered && scanErr == nil && index >= next[producer]
					next[producer] = index + 1
				}

				got = len(events)

				return nil
			})
		result.ordered = result.ordered && err == nil
		result.count += got

		if stop && got == 0 {
			return result
		}
	}
}
