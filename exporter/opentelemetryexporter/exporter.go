package opentelemetryexporter

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	// fixedAttributes is the number of attributes that every event has.
	fixedAttributes = 8
)

var _ exporter.Exporter = &Exporter{}

const (
	defaultTracerName = "semaphore"
	spanName          = "feature_flag.evaluate"
)

// Exporter sends evaluation events as OpenTelemetry logs.
type Exporter struct {
	// TracerProvider is where the tracer comes from: the relay gives it the one of its OpenTelemetry service. Without
	// one the exporter records nothing; it never reads the global provider.
	TracerProvider trace.TracerProvider
	tracer         trace.Tracer
	// TracerName allows overriding the OpenTelemetry tracer name.
	// Default: semaphore
	TracerName string
	once       sync.Once
}

// Export sends the events as OpenTelemetry logs.
func (e *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	e.init()

	for _, evt := range events {
		featureEvent, ok := evt.(*exporter.FeatureEvent)
		if !ok {
			continue
		}

		e.createSpan(ctx, featureEvent)
	}

	return nil
}

// IsBulk returns false: this exporter sends each event on its own as an OpenTelemetry log record,
// it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
}

func (e *Exporter) init() {
	e.once.Do(func() {
		if e.TracerName == "" {
			e.TracerName = defaultTracerName
		}

		if e.TracerProvider != nil {
			e.tracer = e.TracerProvider.Tracer(e.TracerName)

			return
		}

		e.tracer = noop.NewTracerProvider().Tracer(e.TracerName)
	})
}

func (e *Exporter) createSpan(ctx context.Context, event *exporter.FeatureEvent) {
	logger := logctx.From(ctx)
	startTime := time.Unix(event.CreationDate, 0)

	_, span := e.tracer.Start(
		ctx,
		spanName,
		trace.WithTimestamp(startTime),
	)
	defer span.End()

	logger.DebugContext(ctx, "Exporting feature flag evaluation")

	// A span that nobody records (no tracer provider, or a sampler that dropped it) takes no attribute: building
	// them would be work for nothing.
	if !span.IsRecording() {
		return
	}

	// Collect all attributes into a single slice, then set them once on the span.
	attributes := make([]attribute.KeyValue, 0, fixedAttributes+len(event.Metadata))
	attributes = append(attributes,
		attribute.String("feature_flag.key", event.Key),
		attribute.String("feature_flag.user_key", event.UserKey),
		attribute.String("feature_flag.context_kind", event.ContextKind),
		attribute.String("feature_flag.variation", event.Variation),
		attribute.Bool("feature_flag.default", event.Default),
		attribute.String("feature_flag.version", event.Version),
		attribute.String("feature_flag.source", event.Source),
	)


	// Value (safe stringification)
	if event.Value != nil {
		b, err := jsonv2.Marshal(event.Value, jsonkit.Wire())
		if err != nil {
			logger.DebugContext(
				ctx,
				"failed to marshal feature flag value for otel attribute",
				slog.Any("error", err),
			)
		} else {
			attributes = append(attributes, attribute.String("feature_flag.value", string(b)))
		}
	}

	// Metadata
	for k, val := range event.Metadata {
		key := "feature_flag.metadata." + k

		switch value := val.(type) {
		case bool:
			attributes = append(attributes, attribute.Bool(key, value))
		case int:
			attributes = append(attributes, attribute.Int(key, value))
		case int64:
			attributes = append(attributes, attribute.Int64(key, value))
		case float64:
			attributes = append(attributes, attribute.Float64(key, value))
		case string:
			attributes = append(attributes, attribute.String(key, value))
		default:
			attributes = append(attributes, attribute.String(key, fmt.Sprint(val)))
		}
	}

	logger.DebugContext(ctx, "Setting span attributes for feature flag evaluation")
	// Apply all attributes in a single call to reduce overhead.
	if len(attributes) > 0 {
		span.SetAttributes(attributes...)
	}

	// Status
	if event.Default {
		span.SetStatus(codes.Error, "default value used")
	} else {
		span.SetStatus(codes.Ok, "evaluation successful")
	}

	logger.DebugContext(ctx, "Feature flag evaluation span status set")
}
