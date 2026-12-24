package semaphore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// maxCreationDateSeconds is the last creation date, in seconds, that is not in milliseconds (year 2286).
	maxCreationDateSeconds = 9999999999
)

// CollectEvalData is the controller of the endpoint that collects the events of the providers.
type CollectEvalData struct {
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
	tracing        tracing.Providers
	// logEnabled tells whether a level is logged without building the request logger; nil means it is.
	logEnabled LevelCheck
	// bodies bounds the bytes of the bodies being decoded and handled.
	bodies *inFlight
	// maxEvents is the largest number of events in one request.
	maxEvents int
}

// CollectEvalDataInput is the request of the data collector endpoint.
type CollectEvalDataInput struct {
	Request

	// RawBody is the JSON document of a model.CollectEvalDataRequest, the handler decodes it.
	RawBody []byte `contentType:"application/json"`
}

// CollectEvalDataOutput is the response of the data collector endpoint.
type CollectEvalDataOutput struct {
	Body model.CollectEvalDataResponse
}

// eventCounts is what became of one event: one of tracked, evaluated and refused is 1, or none of them when the event
// was counted as ingested although it was not taken (a flag set that does not tell). invalid is 1 when the event
// could not be converted, millis is 1 when its creation date was in milliseconds.
type eventCounts struct {
	tracked, evaluated, refused, invalid, millis int
}

// publicFilter keeps the events of a caller to the flags of its own flag set: a feature event for a flag that the flag
// set does not hold is refused, so a caller cannot send events for the flags of another flag set to the exporters that
// the flag sets share. A tracking event has no flag key and is not held to it. The zero value refuses nothing.
type publicFilter struct {
	scope   service.PublicScope
	refused int
}

// NewCollectEvalData initialize the controller for the /data/collector endpoint. A request of more than maxEvents
// events is refused with 413 and nothing of it is ingested; zero or less is [DefaultCollectorMaxEvents].
func NewCollectEvalData(
	flagsetManager service.FlagSetResolver,
	metrics *metric.Metrics,
	maxEvents int,
	opts ...Option,
) *CollectEvalData {
	if maxEvents <= 0 {
		maxEvents = DefaultCollectorMaxEvents
	}

	return &CollectEvalData{
		flagsetManager: flagsetManager,
		metrics:        metrics,
		maxEvents:      maxEvents,
		tracing:        TracingOf(opts),
		bodies:         &inFlight{limit: DefaultCollectorMaxInFlightBytes},
	}
}

// WithLogEnabled sets the check that tells whether a log level is on, so that the handler builds the request logger
// only for a record that is written. It returns the handler.
func (h *CollectEvalData) WithLogEnabled(check LevelCheck) *CollectEvalData {
	h.logEnabled = check

	return h
}

// WithMaxInFlightBytes sets the most bytes of bodies decoded and handled at one time (a request that does not fit
// gets 503); zero or less keeps [DefaultCollectorMaxInFlightBytes]. It returns the handler.
func (h *CollectEvalData) WithMaxInFlightBytes(limit int64) *CollectEvalData {
	if limit > 0 {
		h.bodies.limit = limit
	}

	return h
}

// bindFailure is the error of a body that cannot be bound. The text of the answer is the one of the decoder: the
// library words an error of its own types as it is, and puts the Go type and the path before the others. A decode error
// that the body itself returns (a syntax fault) gives the error of the decoder back, without that wording; one that the
// element loop wrapped keeps the whole text.
func bindFailure(bindErr error) error {
	if failure, ok := errors.AsType[*decodeError](bindErr); ok {
		bindErr = helper.WrapHTTPError(http.StatusBadRequest, failure.cause)
	}

	return fmt.Errorf("binding the evaluation data: %w", helper.WrapHTTPErrorMessage(
		http.StatusBadRequest, "collectEvalData: invalid input data", bindErr))
}

// Handle is the entry point for the data/collector endpoint.
func (h *CollectEvalData) Handle(ctx context.Context, input *CollectEvalDataInput) (*CollectEvalDataOutput, error) {
	ctx, span := h.tracing.Tracer().Start(ctx, "collectEventData")
	defer span.End()

	// the body was read whole, under its limit and deadline: it takes its share from here, where decoding starts to
	// multiply its size, until the events were handed over
	release, budgetErr := h.bodies.take(len(input.RawBody))
	if budgetErr != nil {
		return nil, budgetErr
	}

	defer release()

	decoded, bindErr := h.bind(input)
	if bindErr != nil {
		return nil, bindErr
	}

	events, meta := decoded.Events.items, decoded.Meta.values

	if !decoded.Events.present {
		return nil, fmt.Errorf(
			"checking the evaluation data: %w",
			helper.NewHTTPError(http.StatusBadRequest, "collectEvalData: invalid input data"),
		)
	}

	if span.IsRecording() {
		span.SetAttributes(attribute.Int("collectEventData.eventCollectionSize", len(events)))
	}

	// The flag set is looked up after the body is read, not taken from the authentication: the events are
	// acknowledged to the flag set, which must not have been closed by a reload while the body was received.
	flagset, httpErr := helper.AuthenticatedFlagSet(h.flagsetManager, input.APIKey(), input.KeySource())
	if httpErr != nil {
		return nil, fmt.Errorf("getting the flag set of the evaluation data: %w", httpErr)
	}

	var counterTracking, counterEvaluation int
	// notIngested counts the events that did not reach the exporters of a flag set that tells (the v2 core): the
	// ones that failed conversion and the ones its queue refused.
	notIngested := 0
	// invalid counts the events that failed conversion and millis the creation dates that were in milliseconds: the
	// request logs them once, never one line per event (a caller can send any number of them).
	invalid, millis := 0, 0
	tells := flagset.Capabilities().Events != nil

	// the events of a caller are for the flags of its own flag set, whether it is the public one (no key) or one
	// that its key names: the others are dropped and counted, and the answer is the same whether a flag exists or not.
	// a tracking event has no flag key to check: it is kept, as for the callers with a key
	filter := newPublicFilter(flagset)

	for i := range events {
		// Check if context is cancelled before processing each event, to avoid
		// long delays on large payloads.
		select {
		case <-ctx.Done():
			err := fmt.Errorf("context cancelled after processing %d/%d events: %w",
				i, len(events), ctx.Err())
			span.SetAttributes(
				attribute.Int("processed_tracking", counterTracking),
				attribute.Int("processed_evaluation", counterEvaluation),
				attribute.Int("total_events", len(events)),
			)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())

			return nil, err
		default:
			// all good, keep going
		}

		done := collectOne(flagset, filter, &events[i], meta, tells)
		counterTracking += done.tracked
		counterEvaluation += done.evaluated
		notIngested += done.refused
		invalid += done.invalid
		millis += done.millis
	}

	if (invalid > 0 || millis > 0) && h.logEnabled.On(ctx, slog.LevelDebug) {
		requestlog.From(ctx).LogAttrs(ctx, slog.LevelDebug, "events of the collector that were not taken as they were",
			slog.Int("events", len(events)),
			slog.Int("invalid", invalid),
			slog.Int("creationDateInMilliseconds", millis))
	}

	if span.IsRecording() {
		span.SetAttributes(
			attribute.Int("collectEventData.trackingCollectionSize", counterTracking),
			attribute.Int("collectEventData.evaluationCollectionSize", counterEvaluation),
		)
	}

	h.metrics.IncCollectEvalData(float64(len(events)))

	filter.report()

	return &CollectEvalDataOutput{Body: model.CollectEvalDataResponse{
		IngestedContentCount: len(events) - notIngested,
	}}, nil
}

// bind decodes the body of a request.
func (h *CollectEvalData) bind(input *CollectEvalDataInput) (*CollectEvalDataRequest, error) {
	decoded := &CollectEvalDataRequest{Events: Events{limit: h.maxEvents}}

	bindErr := helper.BindRawBody(input.ContentType(), input.RawBody, decoded)
	if bindErr == nil {
		return decoded, nil
	}

	if tooMany, ok := errors.AsType[*tooManyEventsError](bindErr); ok {
		return nil, fmt.Errorf("binding the evaluation data: %w", helper.NewHTTPError(
			http.StatusRequestEntityTooLarge, "collectEvalData: "+tooMany.Error()))
	}

	return nil, bindFailure(bindErr)
}

// collectOne hands one event to the flag set and says what became of it. An event that could not be converted is
// counted, not logged: the request logs the counts once.
func collectOne(
	flagset service.FlagSet, filter *publicFilter, event *collectedEvent,
	meta exporter.FeatureEventMetadata, tells bool,
) eventCounts {
	if event.isTracking {
		return collectTracking(flagset, event, tells)
	}

	if filter.refuses(event.flagKey) {
		return eventCounts{refused: 1}
	}

	return collectFeature(flagset, event, meta, tells)
}

// collectTracking hands a tracking event to the flag set. A tracking event has no flag key to check against the flags
// of the flag set, so it is kept. A flag
// set that tells counts the event as not ingested when it could not be converted or its queue refused it.
func collectTracking(flagset service.FlagSet, event *collectedEvent, tells bool) eventCounts {
	if event.tracking == nil {
		return eventCounts{refused: boolToInt(tells), invalid: 1}
	}

	if !collectTrackingEvent(flagset, event.tracking) {
		return eventCounts{refused: 1, millis: event.millis}
	}

	return eventCounts{tracked: 1, millis: event.millis}
}

// collectTrackingEvent hands the event to the flag set and reports whether it was accepted, as
// [collectFeatureEvent] does.
func collectTrackingEvent(flagset service.FlagSet, event *exporter.TrackingEvent) bool {
	if acceptor := flagset.Capabilities().Events; acceptor != nil {
		return acceptor.AcceptTrackingEventData(event)
	}

	flagset.CollectTrackingEventData(event)

	return true
}

// collectFeature converts a feature event and hands it to the flag set. A flag set that tells (the v2 core) counts
// only the events it accepted as ingested, any other counts every event that was converted.
func collectFeature(
	flagset service.FlagSet, event *collectedEvent, meta exporter.FeatureEventMetadata, tells bool,
) eventCounts {
	if event.feature == nil {
		return eventCounts{refused: boolToInt(tells), invalid: 1}
	}

	if meta != nil {
		event.feature.Metadata = meta
	}

	if !collectFeatureEvent(flagset, event.feature) {
		return eventCounts{refused: 1, millis: event.millis}
	}

	return eventCounts{evaluated: 1, millis: event.millis}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// collectFeatureEvent hands the event to the flag set and reports whether it was accepted. A flag set that has a
// bounded queue (the config v2 core) says when it dropped the event; any other flag set always accepts.
func collectFeatureEvent(flagset service.FlagSet, event *exporter.FeatureEvent) bool {
	if acceptor := flagset.Capabilities().Events; acceptor != nil {
		return acceptor.AcceptEventData(event)
	}

	flagset.CollectEventData(event)

	return true
}

// formatCreationDate returns the creation date in seconds, and 1 when the input was in milliseconds.
func formatCreationDate(input int64) (int64, int) {
	if input > maxCreationDateSeconds {
		// if we receive a timestamp in milliseconds, we convert it to seconds
		// but since it is totally possible to have a timestamp in seconds that is bigger than 9999999999
		// we will accept timestamp up to 9999999999 (2286-11-20 18:46:39 +0100 CET)
		// the first ten digits of the number are what is left when the last digits are cut one by one
		for input > maxCreationDateSeconds {
			input /= 10
		}

		return input, 1
	}

	return input, 0
}

func newPublicFilter(flagset service.FlagSet) *publicFilter {
	return &publicFilter{scope: flagset.Capabilities().Public, refused: 0}
}

// refuses reports whether the event is for a flag that is not one of the flag set, and counts it.
func (f *publicFilter) refuses(flagKey string) bool {
	if f.scope == nil || f.scope.HasFlag(flagKey) {
		return false
	}

	f.refused++

	return true
}

// report counts the refused events.
func (f *publicFilter) report() {
	if f.scope != nil {
		f.scope.DropNotPublic(f.refused)
	}
}
