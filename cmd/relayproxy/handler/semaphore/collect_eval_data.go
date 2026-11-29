package semaphore

import (
	"context"
	"encoding/json"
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
	"github.com/blackbirdworks/semaphore/cmdhelpers/cmdlog"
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
}

// NewCollectEvalData initialize the controller for the /data/collector endpoint.
func NewCollectEvalData(
	flagsetManager service.FlagSetResolver,
	metrics *metric.Metrics,
) *CollectEvalData {
	return &CollectEvalData{
		flagsetManager: flagsetManager,
		metrics:        metrics,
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

	reqBody := new(model.CollectEvalDataRequest)

	bindErr := helper.BindRawBody(input.ContentType(), input.RawBody, reqBody)
	if bindErr != nil {
		return nil, fmt.Errorf("binding the evaluation data: %w", helper.NewHTTPError(
			http.StatusBadRequest,
			fmt.Sprintf("collectEvalData: invalid input data %v", bindErr)))
	}

	if reqBody.Events == nil {
		return nil, fmt.Errorf(
			"checking the evaluation data: %w",
			helper.NewHTTPError(http.StatusBadRequest, "collectEvalData: invalid input data"),
		)
	}

	span.SetAttributes(attribute.Int("collectEventData.eventCollectionSize", len(reqBody.Events)))

	// The flag set is looked up after the body is read, not taken from the authentication: the events are
	// acknowledged to the flag set, which must not have been closed by a reload while the body was received.
	flagset, httpErr := helper.FlagSet(h.flagsetManager, input.APIKey())
	if httpErr != nil {
		return nil, fmt.Errorf("getting the flag set of the evaluation data: %w", httpErr)
	}

	logger := logging.FromContext(ctx)

	var counterTracking, counterEvaluation int
	// notIngested counts the feature events that did not reach the exporters of a flag set that tells (the v2 core):
	// the ones that failed conversion and the ones its queue refused.
	notIngested := 0
	_, tells := flagset.(service.EventAcceptor)

	// a caller without a key is a caller of the public flags only: its events are for these flags, the others are
	// dropped and counted, and the answer is the same whether a flag exists or not
	filter := newPublicFilter(flagset)

	for i, event := range reqBody.Events {
		// Check if context is cancelled before processing each event, to avoid
		// long delays on large payloads.
		select {
		case <-ctx.Done():
			err := fmt.Errorf("context cancelled after processing %d/%d events: %w",
				i, len(reqBody.Events), ctx.Err())
			span.SetAttributes(
				attribute.Int("processed_tracking", counterTracking),
				attribute.Int("processed_evaluation", counterEvaluation),
				attribute.Int("total_events", len(reqBody.Events)),
			)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())

			return nil, err
		default:
			// all good, keep going
		}

		done := collectOne(ctx, flagset, filter, event, reqBody.Meta, tells, logger)
		counterTracking += done.tracked
		counterEvaluation += done.evaluated
		notIngested += done.refused
	}

	span.SetAttributes(attribute.Int("collectEventData.trackingCollectionSize", counterTracking))
	span.SetAttributes(
		attribute.Int("collectEventData.evaluationCollectionSize", counterEvaluation),
	)
	h.metrics.IncCollectEvalData(float64(len(reqBody.Events)))

	filter.report()

	return &CollectEvalDataOutput{Body: model.CollectEvalDataResponse{
		IngestedContentCount: len(reqBody.Events) - notIngested,
	}}, nil
}

// eventCounts is what became of one event: one of the counts is 1.
type eventCounts struct {
	tracked, evaluated, refused int
}

// collectOne hands one event to the flag set and says what became of it: one of the three counts is 1. A tracking
// event that could not be converted is logged and counted as none.
func collectOne(
	ctx context.Context, flagset service.FlagSet, filter *publicFilter, event map[string]any,
	meta exporter.FeatureEventMetadata, tells bool, logger *slog.Logger,
) eventCounts {
	if event["kind"] == "tracking" {
		switch collectTracking(ctx, flagset, filter, event, logger) {
		case trackingCollected:
			return eventCounts{tracked: 1}
		case trackingRefused:
			return eventCounts{refused: 1}
		case trackingInvalid:
		}

		return eventCounts{}
	}

	if filter.refuses(event) || !collectFeature(ctx, flagset, event, meta, tells, logger) {
		return eventCounts{refused: 1}
	}

	return eventCounts{evaluated: 1}
}

// trackingOutcome is what became of a tracking event.
type trackingOutcome int

const (
	// trackingCollected: the event was handed to the exporters.
	trackingCollected trackingOutcome = iota
	// trackingRefused: the caller has no key, a tracking event has no flag key to check against the public flags.
	trackingRefused
	// trackingInvalid: the event could not be converted, it is logged and left out.
	trackingInvalid
)

// collectTracking hands a tracking event to the flag set, unless the caller has no key.
func collectTracking(
	ctx context.Context, flagset service.FlagSet, filter *publicFilter, event map[string]any, logger *slog.Logger,
) trackingOutcome {
	if filter.refusesTracking() {
		return trackingRefused
	}

	trackingEv, err := convertTrackingEvent(ctx, event, logger)
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError, "impossible to convert the event to a tracking event", cmdlog.Err(err))

		return trackingInvalid
	}

	flagset.CollectTrackingEventData(trackingEv)

	return trackingCollected
}

// collectFeature converts a feature event and hands it to the flag set. It reports whether the event counts as
// ingested: a flag set that tells (the v2 core) counts only the events it accepted, any other counts every event that
// was converted.
func collectFeature(
	ctx context.Context, flagset service.FlagSet, event map[string]any, meta exporter.FeatureEventMetadata,
	tells bool, logger *slog.Logger,
) bool {
	featureEv, err := convertFeatureEvent(ctx, event, meta, logger)
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError, "impossible to convert the event to a feature event", cmdlog.Err(err))

		return !tells
	}

	return collectFeatureEvent(flagset, featureEv)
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

func convertTrackingEvent(
	ctx context.Context,
	event map[string]any,
	logger *slog.Logger,
) (*exporter.TrackingEvent, error) {
	var trackingEv exporter.TrackingEvent

	marshalled, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal tracking event: %w", err)
	}

	err = json.Unmarshal(marshalled, &trackingEv)
	if err != nil {
		return nil, fmt.Errorf("unmarshal tracking event: %w", err)
	}

	trackingEv.CreationDate = formatCreationDate(ctx, trackingEv.CreationDate, logger)

	return &trackingEv, nil
}

func convertFeatureEvent(
	ctx context.Context,
	event map[string]any,
	metadata exporter.FeatureEventMetadata,
	logger *slog.Logger) (*exporter.FeatureEvent, error) {
	var featureEv exporter.FeatureEvent

	err := mapstructure.Decode(event, &featureEv)
	if err != nil {
		return nil, fmt.Errorf("decode feature event: %w", err)
	}

	if featureEv.Source == "" {
		featureEv.Source = "PROVIDER_CACHE"
	}

	if metadata != nil {
		featureEv.Metadata = metadata
	}

	featureEv.CreationDate = formatCreationDate(ctx, featureEv.CreationDate, logger)

	return &featureEv, nil
}

func formatCreationDate(ctx context.Context, input int64, logger *slog.Logger) int64 {
	if input > maxCreationDateSeconds {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"creationDate received is in milliseconds, we convert it to seconds",
			slog.Int64("creationDate", input))
		// if we receive a timestamp in milliseconds, we convert it to seconds
		// but since it is totally possible to have a timestamp in seconds that is bigger than 9999999999
		// we will accept timestamp up to 9999999999 (2286-11-20 18:46:39 +0100 CET)
		converted, _ := strconv.ParseInt(
			strconv.FormatInt(input, 10)[:10], 10, 64)

		return converted
	}

	return input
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

// refusesTracking reports whether a tracking event is refused, and counts it: the events of a caller without a key
// (the public flag set) never reach the tracking exporters.
func (f *publicFilter) refusesTracking() bool {
	if f.scope == nil {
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
