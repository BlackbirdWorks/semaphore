package semaphore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/evaluation"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

const (
	env = "env"
)

const (
	// The number of workers is half the CPUs, at most maxWorkers.
	maxWorkers     = 4
	workersDivisor = 2
)

// eventBatchSize is the maximum number of events a worker hands to the exporter at once.
const eventBatchSize = 256

// dropLogInterval is the minimum delay between two warnings about dropped evaluation events.
const dropLogInterval = 10 * time.Second

var (
	errSemaphoreIsNotInitialised = errors.New("semaphore is not initialised, default value is used")
)

var errNotPresentOrDisabled = errors.New("is not present or disabled")

// BoolVariation return the value of the flag in boolean.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) BoolVariation(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue bool,
) (bool, error) {
	res, err := g.BoolVariationDetails(flagKey, ctx, defaultValue)

	return res.Value, err
}

// BoolVariationDetails return the details of the evaluation for boolean flag.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) BoolVariationDetails(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue bool,
) (model.VariationResult[bool], error) {
	res, err := getVariation(g, flagKey, ctx, defaultValue)
	notifyVariation(g, flagKey, ctx, res)

	return res, err
}

// IntVariation return the value of the flag in int.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) IntVariation(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue int,
) (int, error) {
	res, err := g.IntVariationDetails(flagKey, ctx, defaultValue)

	return res.Value, err
}

// IntVariationDetails return the details of the evaluation for int flag.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) IntVariationDetails(flagKey string, ctx ffcontext.Context, defaultValue int,
) (model.VariationResult[int], error) {
	res, err := getVariation(g, flagKey, ctx, defaultValue)
	notifyVariation(g, flagKey, ctx, res)

	return res, err
}

// Float64Variation return the value of the flag in float64.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) Float64Variation(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue float64,
) (float64, error) {
	res, err := g.Float64VariationDetails(flagKey, ctx, defaultValue)

	return res.Value, err
}

// Float64VariationDetails return the details of the evaluation for float64 flag.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) Float64VariationDetails(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue float64,
) (model.VariationResult[float64], error) {
	res, err := getVariation(g, flagKey, ctx, defaultValue)
	notifyVariation(g, flagKey, ctx, res)

	return res, err
}

// StringVariation return the value of the flag in string.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) StringVariation(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue string,
) (string, error) {
	res, err := g.StringVariationDetails(flagKey, ctx, defaultValue)

	return res.Value, err
}

// StringVariationDetails return the details of the evaluation for string flag.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) StringVariationDetails(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue string,
) (model.VariationResult[string], error) {
	res, err := getVariation(g, flagKey, ctx, defaultValue)
	notifyVariation(g, flagKey, ctx, res)

	return res, err
}

// JSONArrayVariation return the value of the flag in []any.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) JSONArrayVariation(
	flagKey string, ctx ffcontext.Context, defaultValue []any,
) ([]any, error) {
	res, err := g.JSONArrayVariationDetails(flagKey, ctx, defaultValue)

	return res.Value, err
}

// JSONArrayVariationDetails return the details of the evaluation for []any flag.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) JSONArrayVariationDetails(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue []any,
) (model.VariationResult[[]any], error) {
	res, err := getVariation(g, flagKey, ctx, defaultValue)
	notifyVariation(g, flagKey, ctx, res)

	// the exporter keeps the value of the event: the caller gets a copy, it can change it.
	res.Value = ownedArray(res.Value)

	return res, err
}

// JSONVariation return the value of the flag in map[string]any.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) JSONVariation(
	flagKey string, ctx ffcontext.Context, defaultValue map[string]any,
) (map[string]any, error) {
	res, err := g.JSONVariationDetails(flagKey, ctx, defaultValue)

	return res.Value, err
}

// JSONVariationDetails return the details of the evaluation for []any flag.
// An error is return if you don't have init the library before calling the function.
// If the key does not exist we return the default value.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) JSONVariationDetails(
	flagKey string,
	ctx ffcontext.Context,
	defaultValue map[string]any,
) (model.VariationResult[map[string]any], error) {
	res, err := getVariation(g, flagKey, ctx, defaultValue)
	notifyVariation(g, flagKey, ctx, res)

	// the exporter keeps the value of the event: the caller gets a copy, it can change it.
	res.Value = ownedObject(res.Value)

	return res, err
}

// RawVariation return the raw value of the flag (without any types).
// This raw result is mostly used by software built on top of semaphore such as
// semaphore relay proxy.
// If you are using directly the library you should avoid calling this function.
// The value of an object or array flag is the one of the cache, shared by every evaluation (the relay proxy
// only serialises it, the copy would cost an allocation per evaluation): never modify it. The typed
// JSONVariation and JSONArrayVariation methods return a copy. The metadata always belongs to the caller.
// Note: Use this function only if you are using multiple semaphore instances.
func (g *Client) RawVariation(
	flagKey string,
	ctx ffcontext.Context,
	sdkDefaultValue any,
) (model.RawVarResult, error) {
	res, err := getVariation(g, flagKey, ctx, sdkDefaultValue)
	notifyVariation(g, flagKey, ctx, res)

	return model.RawVarResult(res), err
}

// ownedObject returns a copy of an object value: the value of the cache is shared by every evaluation.
func ownedObject(val map[string]any) map[string]any {
	if val == nil {
		return nil
	}

	// CloneValue returns the type it receives for an object or an array.
	//nolint:errcheck // CloneValue preserves the concrete container type
	owned, _ := flagdef.CloneValue(val).(map[string]any)

	return owned
}

// ownedArray returns a copy of an array value: the value of the cache is shared by every evaluation.
func ownedArray(val []any) []any {
	if val == nil {
		return nil
	}

	// CloneValue returns the type it receives for an object or an array.
	//nolint:errcheck // CloneValue preserves the concrete container type
	owned, _ := flagdef.CloneValue(val).([]any)

	return owned
}

// getFlagFromCache try to get the flag from the cache.
// It returns an error if the cache is not init or if the flag is not present or disabled.
func (g *Client) getFlagFromCache(flagKey string) (*flagdef.InternalFlag, error) {
	f, err := g.retrieverManager.GetFlag(flagKey)
	if err != nil {
		return f, fmt.Errorf("flag %v %w", flagKey, errNotPresentOrDisabled)
	}

	return f, nil
}

// CollectEventData is collecting events and sending them to the data exporter to be stored.
func (g *Client) CollectEventData(event *exporter.FeatureEvent) {
	if g != nil && g.featureEventDataExporter != nil {
		// Add event in the exporter
		g.featureEventDataExporter.AddEvent(event)
	}
}

// queueEvents adds the events in the exporter without waiting for a flush (see exporter.Manager.QueueEvents).
func (g *Client) queueEvents(events []*exporter.FeatureEvent) {
	if g.featureEventDataExporter == nil {
		return
	}

	g.featureEventDataExporter.QueueEvents(events)
}

// CollectTrackingEventData is collecting tracking events and sending them to the data exporter to be stored.
func (g *Client) CollectTrackingEventData(event *exporter.TrackingEvent) {
	if g != nil && g.trackingEventDataExporter != nil {
		// Add event in the exporter
		g.trackingEventDataExporter.AddEvent(event)
	}
}

// notifyVariation is logging the evaluation result for a flag
// if no logger is provided in the configuration we are not logging anything.
func notifyVariation[T model.JSONType](
	client *Client,
	flagKey string,
	ctx ffcontext.Context,
	result model.VariationResult[T],
) {
	if result.TrackEvents && client.featureEventDataExporter != nil {
		// an evaluation without a context is evaluated with an empty one (see InternalFlag.Value): its event too
		if ctx == nil {
			ctx = ffcontext.NewEvaluationContext("")
		}

		// the event describes the context as it was evaluated: with the configured enrichment
		// (only what the event reads is worth merging: the exporter metadata and the anonymous status).
		if enrichment := client.evaluationEnrichment(); changesEventFields(enrichment) {
			ctx = flagdef.NewEnrichedContext(ctx, enrichment)
		}

		event := exporter.NewFeatureEvent(&exporter.FeatureEventParams{
			Context:   ctx,
			FlagKey:   flagKey,
			Value:     result.Value,
			Variation: result.VariationType,
			Failed:    result.Failed,
			Version:   result.Version,
			Source:    "SERVER",
			Metadata:  ctx.ExtractProtectedFields().ExporterMetadata,
		})
		client.enqueueEvent(event)
	}
}

// getVariation is the internal generic func that handle the logic of a variation the result will always
// contain a valid model.VariationResult.
func getVariation[T model.JSONType](
	client *Client,
	flagKey string,
	evaluationCtx ffcontext.Context,
	sdkDefaultValue T,
) (model.VariationResult[T], error) {
	if client == nil {
		return model.VariationResult[T]{
			MetadataOwned: false,
			Value:         sdkDefaultValue,
			VariationType: flagdef.VariationSDKDefault,
			Failed:        true,
			Reason:        flagdef.ReasonError,
			ErrorCode:     flagdef.ErrorCodeProviderNotReady,
			ErrorDetails:  "",
			TrackEvents:   false,
			Version:       "",
			Metadata:      nil,
			Cacheable:     false,
			SegmentStatus: segment.StatusNone,
		}, errSemaphoreIsNotInitialised
	}

	if client.IsOffline() {
		return model.VariationResult[T]{
			MetadataOwned: false,
			Value:         sdkDefaultValue,
			VariationType: flagdef.VariationSDKDefault,
			Failed:        false,
			Reason:        flagdef.ReasonOffline,
			ErrorCode:     "",
			ErrorDetails:  "",
			TrackEvents:   false,
			Version:       "",
			Metadata:      nil,
			Cacheable:     false,
			SegmentStatus: segment.StatusNone,
		}, nil
	}

	targetFlag, err := client.getFlagFromCache(flagKey)
	if err != nil {
		varResult := model.VariationResult[T]{
			MetadataOwned: false,
			Value:         sdkDefaultValue,
			VariationType: flagdef.VariationSDKDefault,
			ErrorCode:     flagdef.ErrorCodeFlagNotFound,
			ErrorDetails:  "",
			Failed:        true,
			Reason:        flagdef.ReasonError,
			TrackEvents:   false,
			Version:       "",
			Metadata:      nil,
			Cacheable:     false,
			SegmentStatus: segment.StatusNone,
		}
		if targetFlag != nil {
			varResult.TrackEvents = targetFlag.IsTrackEvents()
			varResult.Version = targetFlag.GetVersion()
			varResult.Metadata = flagdef.CloneMetadata(targetFlag.GetMetadata())
		}

		return varResult, err
	}

	flagCtx := flagdef.Context{
		DefaultSdkValue:             sdkDefaultValue,
		EvaluationContextEnrichment: client.evaluationEnrichment(),
		Service:                     client.evaluationService,
		Segments:                    client.config.SegmentProvider,
	}

	// the metadata of an answer can be shared by the answers of its flag: the caller gets a map of its own
	return evaluation.EvaluateOwned[T](targetFlag, flagKey, evaluationCtx, flagCtx, sdkDefaultValue)
}

// startEventWorker starts the goroutines that move the evaluation events from the queue to the
// exporters. It does nothing when there is no exporter for the evaluation events.
func (g *Client) startEventWorker(ctx context.Context) {
	if g.featureEventDataExporter == nil {
		return
	}

	size := g.config.EventQueueSize
	if size <= 0 {
		size = DefaultEventQueueSize
	}

	g.eventQueue = make(chan *exporter.FeatureEvent, size)
	g.eventWorkerStop = make(chan struct{})

	g.dropSignal = make(chan struct{}, 1)
	// the workers outlive the initialization: they keep the values of ctx but not its cancellation
	logCtx := logctx.With(context.WithoutCancel(ctx), g.config.internalLogger)

	go g.reportDrops(ctx)
	// A single worker adds about 600k events/s to the exporters (one mutex and a copy of the event
	// per event): a few workers keep up with an evaluation rate of millions per second. The price is the order: with
	// several workers on the one queue the events of one user reach an exporter in no fixed order. The library does
	// not promise the order of the events (the relay does, with one worker, see the events package of the relay).
	workers := max(1, min(maxWorkers, runtime.GOMAXPROCS(0)/workersDivisor))
	for range workers {
		g.evalExporterWg.Go(func() { g.runEventWorker(logCtx) })
	}
}

// runEventWorker moves the events of the queue to the exporters until the client is closed,
// then drains what is left in the queue. The events that are already waiting are handed over
// together, which takes the lock of the exporter's store once per batch instead of once per event.
func (g *Client) runEventWorker(ctx context.Context) {
	batch := make([]*exporter.FeatureEvent, 0, eventBatchSize)
	drain := func() {
		for len(batch) < eventBatchSize {
			select {
			case event := <-g.eventQueue:
				batch = append(batch, event)
			default:
				return
			}
		}
	}

	for {
		select {
		case event := <-g.eventQueue:
			batch = append(batch[:0], event)

			drain()
			g.queueGuarded(ctx, batch)
			// the events are the exporters' now: do not pin them until the next burst
			clear(batch)
		case <-g.eventWorkerStop:
			for {
				clear(batch)

				batch = batch[:0]

				drain()

				if len(batch) == 0 {
					return
				}

				g.queueGuarded(ctx, batch)
			}
		}
	}
}

// queueGuarded hands a batch to the exporters. A panic of an exporter is logged by the logger of the client and drops
// that batch: the worker goes on with the next one, so that a bug of an exporter never crashes the application that
// embeds the client.
func (g *Client) queueGuarded(ctx context.Context, batch []*exporter.FeatureEvent) {
	panicguard.Run(ctx, "queue evaluation events", func() { g.queueEvents(batch) })
}

// enqueueEvent hands the event to the worker without ever blocking the evaluation. The caller checked that the
// client has an exporter, so startEventWorker made the queue.
// If the queue is full the event is dropped and counted.
func (g *Client) enqueueEvent(event *exporter.FeatureEvent) {
	g.eventAdmission.RLock()

	if g.closing {
		// the client is closing (an evaluation that was running when its flag set was removed, for
		// example): the workers are draining or gone, hand the event to the exporters directly so
		// that their final flush exports it.
		g.eventAdmission.RUnlock()
		g.CollectEventData(event)

		return
	}

	select {
	case g.eventQueue <- event:
		g.eventAdmission.RUnlock()
	default:
		g.eventAdmission.RUnlock()
		g.droppedEvents.Add(1)
		// never log here: an evaluation must not wait for the log sink (see reportDrops).
		select {
		case g.dropSignal <- struct{}{}:
		default: // a warning is already pending
		}
	}
}

// reportDrops writes (at most once every dropLogInterval) the warning about the events dropped
// because the queue was full. It runs in its own goroutine, which is not waited by Close, so that
// a slow or blocked log sink never delays an evaluation, a worker or the shutdown.
func (g *Client) reportDrops(ctx context.Context) {
	// the warnings outlive the initialization, so they keep the values of ctx but not its cancellation.
	logCtx := context.WithoutCancel(ctx)

	stopCtx, cancel := ctxwait.WithStop(logCtx, g.eventWorkerStop)
	defer cancel()

	for {
		select {
		case <-g.dropSignal:
		case <-stopCtx.Done():
			return
		}

		g.config.internalLogger.ErrorContext(
			logCtx, "the exporters are not keeping up, evaluation events are dropped (drop-newest)",
			slog.Int64("totalDroppedEvents", g.droppedEvents.Load()))

		if ctxwait.Sleep(stopCtx, dropLogInterval) != nil {
			return
		}
	}
}

// DroppedEvents returns the number of events that have been dropped since the start because the
// exporters were not able to keep up (queue between the evaluations and the exporters full, or
// exporter queue at its MaxQueuedEvents limit). It is 0 in a healthy setup.
func (g *Client) DroppedEvents() int64 {
	if g == nil {
		return 0
	}

	total := g.droppedEvents.Load()
	if g.featureEventDataExporter != nil {
		total += g.featureEventDataExporter.DroppedEvents()
	}

	if g.trackingEventDataExporter != nil {
		total += g.trackingEventDataExporter.DroppedEvents()
	}

	return total
}

// evaluationEnrichment returns the evaluation context enrichment of the configuration with the
// environment ("env") merged in. It is built once and must be treated as read-only: the
// evaluations are concurrent.
func (g *Client) evaluationEnrichment() map[string]any {
	g.enrichmentOnce.Do(func() {
		enrichment := maps.Clone(g.config.EvaluationContextEnrichment)
		if g.config.Environment != "" {
			if enrichment == nil {
				enrichment = make(map[string]any, 1)
			}

			enrichment[env] = g.config.Environment
		}

		g.enrichment = enrichment
	})

	return g.enrichment
}

// changesEventFields tells if the enrichment sets an attribute that an evaluation event reads.
func changesEventFields(enrichment map[string]any) bool {
	protected := ffcontext.HasReservedKey(enrichment)
	_, anonymous := enrichment["anonymous"]

	return protected || anonymous
}
