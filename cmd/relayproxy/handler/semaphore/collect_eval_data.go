package semaphore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/go-viper/mapstructure/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmdhelpers/configfile"
	"github.com/blackbirdworks/semaphore/exporter"
)

const (
	// maxCreationDateSeconds is the last creation date, in seconds, that is not in milliseconds (year 2286).
	maxCreationDateSeconds = 9999999999
)

// CollectEvalData is the controller of the endpoint that collects the events of the providers.
type CollectEvalData struct {
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
	// maxEvents is the largest number of events in one request.
	maxEvents int
}

// NewCollectEvalData initialize the controller for the /data/collector endpoint. A request of more than maxEvents
// events is refused with 413 and nothing of it is ingested; zero or less is [DefaultCollectorMaxEvents].
func NewCollectEvalData(
	flagsetManager service.FlagSetResolver,
	metrics *metric.Metrics,
	maxEvents int,
) *CollectEvalData {
	if maxEvents <= 0 {
		maxEvents = DefaultCollectorMaxEvents
	}

	return &CollectEvalData{
		flagsetManager: flagsetManager,
		metrics:        metrics,
		maxEvents:      maxEvents,
	}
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
	ctx, span := otel.Tracer(configfile.OtelTracerName).Start(ctx, "collectEventData")
	defer span.End()

	decoded := CollectEvalDataRequest{Events: boundedEvents{limit: h.maxEvents}}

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

	if events == nil {
		return nil, fmt.Errorf(
			"checking the evaluation data: %w",
			helper.NewHTTPError(http.StatusBadRequest, "collectEvalData: invalid input data"),
		)
	}

	span.SetAttributes(attribute.Int("collectEventData.eventCollectionSize", len(events)))

	// The flag set is looked up after the body is read, not taken from the authentication: the events are
	// acknowledged to the flag set, which must not have been closed by a reload while the body was received.
	flagset, httpErr := helper.FlagSet(h.flagsetManager, input.APIKey())
	if httpErr != nil {
		return nil, fmt.Errorf("getting the flag set of the evaluation data: %w", httpErr)
	}

	logger := logging.FromContext(ctx)

	var counterTracking, counterEvaluation int
	// notIngested counts the events that did not reach the exporters of a flag set that tells (the v2 core): the
	// ones that failed conversion and the ones its queue refused.
	notIngested := 0
	// invalid counts the events that failed conversion and millis the creation dates that were in milliseconds: the
	// request logs them once, never one line per event (a caller can send any number of them).
	invalid, millis := 0, 0
	_, tells := flagset.(service.EventAcceptor)

	// a caller without a key is a caller of the public flags only: its events are for these flags, the others are
	// dropped and counted, and the answer is the same whether a flag exists or not
	filter := newPublicFilter(flagset)

	for i, event := range events {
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

		done := collectOne(flagset, filter, event, meta, tells)
		counterTracking += done.tracked
		counterEvaluation += done.evaluated
		notIngested += done.refused
		invalid += done.invalid
		millis += done.millis
	}

	if invalid > 0 || millis > 0 {
		logger.LogAttrs(ctx, slog.LevelDebug, "events of the collector that were not taken as they were",
			slog.Int("events", len(events)),
			slog.Int("invalid", invalid),
			slog.Int("creationDateInMilliseconds", millis))
	}

	span.SetAttributes(attribute.Int("collectEventData.trackingCollectionSize", counterTracking))
	span.SetAttributes(
		attribute.Int("collectEventData.evaluationCollectionSize", counterEvaluation),
	)
	h.metrics.IncCollectEvalData(float64(len(events)))

	filter.report()

	return &CollectEvalDataOutput{Body: model.CollectEvalDataResponse{
		IngestedContentCount: len(events) - notIngested,
	}}, nil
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
	flagset service.FlagSet, filter *publicFilter, event map[string]any,
	meta exporter.FeatureEventMetadata, tells bool,
) eventCounts {
	if event["kind"] == "tracking" {
		return collectTracking(flagset, event, tells)
	}

	if filter.refuses(event) {
		return eventCounts{refused: 1}
	}

	return collectFeature(flagset, event, meta, tells)
}

// collectTracking hands a tracking event to the flag set. The caller needs no key of its own: a caller without a key
// is a caller of the public flag set, and a tracking event has no flag key to check against the public flags. A flag
// set that tells counts the event as not ingested when it could not be converted or its queue refused it.
func collectTracking(flagset service.FlagSet, event map[string]any, tells bool) eventCounts {
	trackingEv, millis, err := convertTrackingEvent(event)
	if err != nil {
		return eventCounts{refused: boolToInt(tells), invalid: 1}
	}

	if !collectTrackingEvent(flagset, trackingEv) {
		return eventCounts{refused: 1, millis: millis}
	}

	return eventCounts{tracked: 1, millis: millis}
}

// collectTrackingEvent hands the event to the flag set and reports whether it was accepted, as
// [collectFeatureEvent] does.
func collectTrackingEvent(flagset service.FlagSet, event *exporter.TrackingEvent) bool {
	if acceptor, ok := flagset.(service.EventAcceptor); ok {
		return acceptor.AcceptTrackingEventData(event)
	}

	flagset.CollectTrackingEventData(event)

	return true
}

// collectFeature converts a feature event and hands it to the flag set. A flag set that tells (the v2 core) counts
// only the events it accepted as ingested, any other counts every event that was converted.
func collectFeature(
	flagset service.FlagSet, event map[string]any, meta exporter.FeatureEventMetadata, tells bool,
) eventCounts {
	featureEv, millis, err := convertFeatureEvent(event, meta)
	if err != nil {
		return eventCounts{refused: boolToInt(tells), invalid: 1}
	}

	if !collectFeatureEvent(flagset, featureEv) {
		return eventCounts{refused: 1, millis: millis}
	}

	return eventCounts{evaluated: 1, millis: millis}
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
	if acceptor, ok := flagset.(service.EventAcceptor); ok {
		return acceptor.AcceptEventData(event)
	}

	flagset.CollectEventData(event)

	return true
}

// convertTrackingEvent converts the event and says whether its creation date was in milliseconds (1) or not (0).
func convertTrackingEvent(event map[string]any) (*exporter.TrackingEvent, int, error) {
	var trackingEv exporter.TrackingEvent

	marshalled, err := json.Marshal(event)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal tracking event: %w", err)
	}

	err = json.Unmarshal(marshalled, &trackingEv)
	if err != nil {
		return nil, 0, fmt.Errorf("unmarshal tracking event: %w", err)
	}

	var millis int

	trackingEv.CreationDate, millis = formatCreationDate(trackingEv.CreationDate)

	return &trackingEv, millis, nil
}

// convertFeatureEvent converts the event and says whether its creation date was in milliseconds (1) or not (0).
func convertFeatureEvent(
	event map[string]any, metadata exporter.FeatureEventMetadata,
) (*exporter.FeatureEvent, int, error) {
	var featureEv exporter.FeatureEvent

	err := mapstructure.Decode(event, &featureEv)
	if err != nil {
		return nil, 0, fmt.Errorf("decode feature event: %w", err)
	}

	if featureEv.Source == "" {
		featureEv.Source = "PROVIDER_CACHE"
	}

	if metadata != nil {
		featureEv.Metadata = metadata
	}

	var millis int

	featureEv.CreationDate, millis = formatCreationDate(featureEv.CreationDate)

	return &featureEv, millis, nil
}

// formatCreationDate returns the creation date in seconds, and 1 when the input was in milliseconds.
func formatCreationDate(input int64) (int64, int) {
	if input > maxCreationDateSeconds {
		// if we receive a timestamp in milliseconds, we convert it to seconds
		// but since it is totally possible to have a timestamp in seconds that is bigger than 9999999999
		// we will accept timestamp up to 9999999999 (2286-11-20 18:46:39 +0100 CET)
		converted, _ := strconv.ParseInt(
			strconv.FormatInt(input, 10)[:10], 10, 64)

		return converted, 1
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
	scope, ok := flagset.(service.PublicScope)
	if !ok || !scope.IsPublic() {
		return &publicFilter{scope: nil, refused: 0}
	}

	return &publicFilter{scope: scope, refused: 0}
}

// refuses reports whether the event is for a flag that is not public, and counts it.
func (f *publicFilter) refuses(event map[string]any) bool {
	if f.scope == nil || f.scope.HasFlag(flagKeyOf(event)) {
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

// flagKeyOf is the flag key of a feature event, empty when it has none.
func flagKeyOf(event map[string]any) string {
	key, _ := event["key"].(string)

	return key
}
