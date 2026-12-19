package semaphore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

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
	// maxEvents is the largest number of events in one request.
	maxEvents int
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
	}
}

// WithLogEnabled sets the check that tells whether a log level is on, so that the handler builds the request logger
// only for a record that is written. It returns the handler.
func (h *CollectEvalData) WithLogEnabled(check LevelCheck) *CollectEvalData {
	h.logEnabled = check

	return h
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

// Handle is the entry point for the data/collector endpoint.
func (h *CollectEvalData) Handle(ctx context.Context, input *CollectEvalDataInput) (*CollectEvalDataOutput, error) {
	ctx, span := h.tracing.Tracer().Start(ctx, "collectEventData")
	defer span.End()

	decoded := CollectEvalDataRequest{Events: Events{limit: h.maxEvents}}

	bindErr := helper.BindRawBody(input.ContentType(), input.RawBody, &decoded)
	if bindErr != nil {
		if tooMany, ok := errors.AsType[*tooManyEventsError](bindErr); ok {
			return nil, fmt.Errorf("binding the evaluation data: %w", helper.NewHTTPError(
				http.StatusRequestEntityTooLarge, "collectEvalData: "+tooMany.Error()))
		}

		return nil, fmt.Errorf("binding the evaluation data: %w", helper.NewHTTPError(
			http.StatusBadRequest,
			fmt.Sprintf("collectEvalData: invalid input data %v", bindErr)))
	}

	events, meta := decoded.Events.items, decoded.Meta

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
	flagset, httpErr := helper.FlagSet(h.flagsetManager, input.APIKey())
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

	// a caller without a key is a caller of the public flags only: its events are for these flags, the others are
	// dropped and counted, and the answer is the same whether a flag exists or not
	filter := newPublicFilter(flagset)

	// a flag set that takes the events of a request with one hand-off gets them staged in a batch, handed over once
	staged := newStagedEvents(flagset, len(events))

	for i := range events {
		// Check if context is cancelled before processing each event, to avoid
		// long delays on large payloads.
		select {
		case <-ctx.Done():
			counts := [2]int{counterTracking, counterEvaluation}

			return nil, abandonCollect(ctx, span, staged, counts, [2]int{i, len(events)})
		default:
			// all good, keep going
		}

		done := staged.take(flagset, filter, &events[i], meta, tells)
		counterTracking += done.tracked
		counterEvaluation += done.evaluated
		notIngested += done.refused
		invalid += done.invalid
		millis += done.millis
	}

	handed := staged.hand()
	counterTracking += handed.tracked
	counterEvaluation += handed.evaluated
	notIngested += handed.refused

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

// abandonCollect ends a request whose context ended after done of total events: the events before the one that was
// reached are taken (the staged ones reach the exporters, as the ones taken one by one did), and the span tells what was
// processed. counts are the tracking and the evaluation events taken before. It returns the error of the request.
func abandonCollect(ctx context.Context, span trace.Span, staged *stagedEvents, counts, progress [2]int) error {
	handed := staged.hand()
	tracking, evaluation := counts[0]+handed.tracked, counts[1]+handed.evaluated

	err := fmt.Errorf("context cancelled after processing %d/%d events: %w", progress[0], progress[1], ctx.Err())
	span.SetAttributes(
		attribute.Int("processed_tracking", tracking),
		attribute.Int("processed_evaluation", evaluation),
		attribute.Int("total_events", progress[1]),
	)
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())

	return err
}

// eventCounts is what became of one event: one of tracked, evaluated and refused is 1, or none of them when the event
// was counted as ingested although it was not taken (a flag set that does not tell). invalid is 1 when the event
// could not be converted, millis is 1 when its creation date was in milliseconds.
type eventCounts struct {
	tracked, evaluated, refused, invalid, millis int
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

// collectTracking hands a tracking event to the flag set. The caller needs no key of its own: a caller without a key
// is a caller of the public flag set, and a tracking event has no flag key to check against the public flags. A flag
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

// stagedEvents are the events of one request that a flag set takes with one hand-off ([service.BatchEventAcceptor]):
// the request converts them in order, and hands them over once, so that the queue to the exporters is entered once
// per request and not once per event. A nil value is a flag set that does not take them so: its events go one by one.
type stagedEvents struct {
	acceptor service.BatchEventAcceptor
	batch    []exporter.ExportableEvent
}

// newStagedEvents returns the staging of a request of count events, or nil for a flag set without a batch hand-off.
func newStagedEvents(flagset service.FlagSet, count int) *stagedEvents {
	batcher, ok := flagset.Capabilities().Events.(service.BatchEventAcceptor)
	if !ok {
		return nil
	}

	return &stagedEvents{acceptor: batcher, batch: make([]exporter.ExportableEvent, 0, count)}
}

// take converts the event and says what became of it: it is staged for the hand-off, or (without staging) handed to
// the flag set at once by [collectOne].
func (st *stagedEvents) take(
	flagset service.FlagSet, filter *publicFilter, event *collectedEvent,
	meta exporter.FeatureEventMetadata, tells bool,
) eventCounts {
	if st == nil {
		return collectOne(flagset, filter, event, meta, tells)
	}

	return st.stage(filter, event, meta)
}

// stage converts the event like [collectOne] does and keeps it for the hand-off. The flag set tells (it accepts
// events one by one in the same way), so an event that could not be converted counts as not ingested.
func (st *stagedEvents) stage(
	filter *publicFilter, event *collectedEvent, meta exporter.FeatureEventMetadata,
) eventCounts {
	if event.isTracking {
		if event.tracking == nil {
			return eventCounts{refused: 1, invalid: 1}
		}

		st.batch = append(st.batch, event.tracking)

		return eventCounts{millis: event.millis}
	}

	if filter.refuses(event.flagKey) {
		return eventCounts{refused: 1}
	}

	if event.feature == nil {
		return eventCounts{refused: 1, invalid: 1}
	}

	if meta != nil {
		event.feature.Metadata = meta
	}

	st.batch = append(st.batch, event.feature)

	return eventCounts{millis: event.millis}
}

// hand gives the staged events to the flag set and counts what became of them: tracked and evaluated are the ones it
// accepted, by kind, refused the ones it did not. It works on a nil value too, which holds nothing.
func (st *stagedEvents) hand() eventCounts {
	var out eventCounts

	if st == nil || len(st.batch) == 0 {
		return out
	}

	st.acceptor.AcceptEventBatch(st.batch)

	for _, event := range st.batch {
		switch event.(type) {
		case *exporter.TrackingEvent:
			out.tracked++
		case *exporter.FeatureEvent:
			out.evaluated++
		default:
			out.refused++
		}
	}

	st.batch = nil // the dispatcher owns the slice from the hand-off

	return out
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

// publicFilter keeps the events of a caller without a key to the public flags. The zero value, and the filter of a
// flag set that is not the public one, refuse nothing.
type publicFilter struct {
	scope   service.PublicScope
	refused int
}

func newPublicFilter(flagset service.FlagSet) *publicFilter {
	scope := flagset.Capabilities().Public
	if scope == nil || !scope.IsPublic() {
		return &publicFilter{scope: nil, refused: 0}
	}

	return &publicFilter{scope: scope, refused: 0}
}

// refuses reports whether the event is for a flag that is not public, and counts it.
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
