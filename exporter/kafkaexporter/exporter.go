package kafkaexporter

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// scopeName is the instrumentation scope of the producer spans.
	scopeName = "github.com/blackbirdworks/semaphore/exporter/kafkaexporter"

	// The attributes of a messaging span (OpenTelemetry messaging conventions). The topic is the only name they carry:
	// never the key or the content of a message.
	attrMessagingSystem     = "messaging.system"
	attrMessagingDest       = "messaging.destination.name"
	attrMessagingOpName     = "messaging.operation.name"
	attrMessagingOpType     = "messaging.operation.type"
	attrMessagingBatchCount = "messaging.batch.message_count"

	systemKafka   = "kafka"
	operationSend = "send"
)

var _ exporter.Exporter = &Exporter{}

// Settings contains Kafka-specific configurations needed for message creation.
type Settings struct {
	*sarama.Config

	Topic     string   `json:"topic"`
	Addresses []string `json:"addresses"`
	// Tracing are the providers of the relay. With tracing on, every send is a producer span (a child of the span of
	// the context of Export) and the trace context is injected into the headers of the messages, so that a consumer
	// can continue the trace. The zero value (tracing off) adds no span and no header.
	Tracing tracing.Providers `json:"-"`
}

// Exporter sends events to a Kafka topic using a synchronous producer.
type Exporter struct {
	sender sarama.SyncProducer
	// abandoned is closed when the send that an expired context left running ends; nil when none was left. The
	// producer takes one send at a time: the next one waits for it.
	abandoned chan struct{}
	// Format is the output format for the message value.
	// The only available format right now is JSON, and this field provided for future usage.
	// Default: JSON
	Format string
	// Settings contains the Kafka producer's configuration. The Topic and Addresses fields are required. If
	// no sarama.Config is provided a sensible default will be used.
	Settings Settings
}

// Export will produce a message to the Kafka topic. The message's value will contain the event encoded in the
// selected format. Messages are published synchronously and will error immediately on failure.
//
// Sarama takes no context, so the send runs on its own goroutine and Export returns the error of the context when it
// ends first. The send is not stopped: the messages it holds may still reach the broker and are sent again by the next
// flush (the delivery is at least once). The producer never has two sends at once: while an abandoned send runs, the
// next Export waits for it, until its own context ends. The send itself ends within the timeouts of the sarama
// configuration of the exporter.
func (e *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	if e.sender == nil {
		err := e.initializeProducer()
		if err != nil {
			return fmt.Errorf("writer: %w", err)
		}
	}

	messages := make([]*sarama.ProducerMessage, 0, len(events))
	for _, event := range events {
		data, err := e.formatMessage(event)
		if err != nil {
			return fmt.Errorf("format: %w", err)
		}

		messages = append(messages, &sarama.ProducerMessage{
			Topic: e.Settings.Topic,
			Key:   sarama.StringEncoder(event.GetUserKey()),
			Value: sarama.ByteEncoder(data),
		})
	}

	ctx, span := e.startSend(ctx, messages)
	err := e.send(ctx, messages)
	span.finish(ctx, err)

	return err
}

// sendSpan is the producer span of one send; the zero value (tracing off) does nothing.
type sendSpan struct {
	span tracing.Span
}

// startSend starts the producer span of a send, a child of the span of ctx, and injects the trace context into the
// headers of the messages. A producer of a version before 0.11 has no record headers: the span is started, the headers
// are not set (sarama refuses a message with headers then).
func (e *Exporter) startSend(ctx context.Context, messages []*sarama.ProducerMessage) (context.Context, sendSpan) {
	providers := e.Settings.Tracing
	if !providers.Enabled() {
		return ctx, sendSpan{}
	}

	ctx, span := providers.Start(ctx, scopeName, operationSend+" "+e.Settings.Topic, trace.SpanKindProducer)
	if span.IsRecording() {
		span.SetAttributes(
			attribute.String(attrMessagingSystem, systemKafka),
			attribute.String(attrMessagingDest, e.Settings.Topic),
			attribute.String(attrMessagingOpName, operationSend),
			attribute.String(attrMessagingOpType, operationSend),
			attribute.Int(attrMessagingBatchCount, len(messages)))
	}

	if e.Settings.Config != nil && e.Settings.Version.IsAtLeast(sarama.V0_11_0_0) {
		carrier := propagation.MapCarrier{}
		providers.Propagator.Inject(ctx, carrier)

		for _, msg := range messages {
			for key, value := range carrier {
				msg.Headers = append(msg.Headers, sarama.RecordHeader{Key: []byte(key), Value: []byte(value)})
			}
		}
	}

	return ctx, sendSpan{span: span}
}

// finish ends the span; a failed send is an error status without the message (it can carry a secret). A send cut
// because the relay stops is not an error.
func (s sendSpan) finish(ctx context.Context, err error) {
	if err != nil && ctx.Err() == nil {
		s.span.SetStatus(codes.Error, "send failed")
	}

	s.span.End()
}

// Close releases the producer of the exporter. It does nothing for an exporter that never exported, and it can be
// called more than once. It must not run at the same time as Export: the relay calls it after the final flush.
func (e *Exporter) Close() error {
	producer := e.sender
	e.sender = nil

	if producer == nil {
		return nil
	}

	err := producer.Close()

	// the send that was left running ends once the producer is closed: wait for it, so that no goroutine outlives the
	// exporter
	if e.abandoned != nil {
		<-e.abandoned
		e.abandoned = nil
	}

	if err != nil {
		return fmt.Errorf("close kafka producer: %w", err)
	}

	return nil
}

// IsBulk returns false: this exporter sends each event on its own as a Kafka message, it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
}

// send hands the messages to the producer and waits for the answer, or for the end of the context.
func (e *Exporter) send(ctx context.Context, messages []*sarama.ProducerMessage) error {
	if e.abandoned != nil {
		select {
		case <-e.abandoned:
			e.abandoned = nil
		case <-ctx.Done():
			return fmt.Errorf("send: waiting for the earlier send: %w", ctx.Err())
		}
	}

	var (
		producer = e.sender
		done     = make(chan struct{})
		result   = make(chan error, 1)
	)

	go func() {
		defer close(done)

		var sendErr error

		// a panic of the producer is the error of the send: the waiter is always released
		panicErr := panicguard.Call(ctx, "kafka send", func() { sendErr = producer.SendMessages(messages) })

		result <- errors.Join(panicErr, sendErr)
	}()

	select {
	case err := <-result:
		if err != nil {
			return fmt.Errorf("send: %w", err)
		}

		return nil
	case <-ctx.Done():
		e.abandoned = done

		return fmt.Errorf("send: %w", ctx.Err())
	}
}

// initializeProducer runs only once and creates a new producer. If the config is not populated a new
// one will be created with sensible defaults.
func (e *Exporter) initializeProducer() error {
	if e.Settings.Config == nil {
		e.Settings.Config = sarama.NewConfig()
		e.Settings.Producer.Return.Successes = true // Needs to be true for sync producers
	}

	validateErr := e.Settings.Validate()
	if validateErr != nil {
		return fmt.Errorf("invalid configuration: %w", validateErr)
	}

	producer, err := sarama.NewSyncProducer(e.Settings.Addresses, e.Settings.Config)
	if err != nil {
		return fmt.Errorf("producer: %w", err)
	}

	e.sender = producer

	return nil
}

// formatMessage returns the event encoded in the selected format. Will always use JSON for now.
func (*Exporter) formatMessage(event exporter.ExportableEvent) ([]byte, error) {
	b, err := jsonv2.Marshal(event, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal kafka event: %w", err)
	}

	return b, nil
}
