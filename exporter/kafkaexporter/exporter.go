package kafkaexporter

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// scopeName is the instrumentation scope of the producer spans.
	scopeName = "github.com/blackbirdworks/semaphore/exporter/kafkaexporter"

	operationSend = "send"
)

// ErrClosed is the error of an Export that starts after Close began: the exporter sends nothing any more.
var ErrClosed = errors.New("kafka exporter is closed")

var errNoContext = errors.New("the sarama producer takes no context")

// errDialAborted is what the callers that wait for a dial get when the dial ended without a result (a panic).
var errDialAborted = errors.New("producer: the dial did not finish")

var _ exporter.Exporter = &Exporter{}

// Settings contains Kafka-specific configurations needed for message creation.
type Settings struct {
	*sarama.Config

	Topic     string   `json:"topic"`
	Addresses []string `json:"addresses"`
}

// Exporter sends events to a Kafka topic using a synchronous producer.
type Exporter struct {
	// Tracing are the providers of the relay. With tracing on, every send is a producer span (a child of the span of
	// the context of Export) and the trace context is injected into the headers of the messages, so that a consumer
	// can continue the trace. The zero value (tracing off) adds no span and no header.
	Tracing tracing.Providers
	sender  sarama.SyncProducerContext
	dialing *dialCall
	// Format is the output format for the message value.
	// The only available format right now is JSON, and this field provided for future usage.
	// Default: JSON
	Format string
	// Settings contains the Kafka producer's configuration. The Topic and Addresses fields are required. If
	// no sarama.Config is provided a sensible default will be used.
	Settings Settings
	// sending is held for reading by every send in flight; Close takes it for writing, so it waits for them.
	sending sync.RWMutex
	// mu guards sender, dialing and closed.
	mu sync.Mutex
	// closed is set when Close began: Export refuses to start.
	closed bool
}

// sendSpan is the producer span of one send; the zero value (tracing off) does nothing.
type sendSpan struct {
	span trace.Span
}

// dialCall is the one dial in flight: the callers that come meanwhile wait on done.
type dialCall struct {
	err  error
	done chan struct{}
}

// claimed is what one locked step of [Exporter.ensureProducer] found: an error, a ready producer, or the dial in
// flight (owned by the caller when owner is set, with what the dial needs).
type claimed struct {
	err       error
	call      *dialCall
	config    *sarama.Config
	addresses []string
	ready     bool
	owner     bool
}

// Export will produce a message to the Kafka topic. The message's value will contain the event encoded in the
// selected format. Messages are published synchronously and will error immediately on failure.
//
// The send takes the context of Export ([sarama.SyncProducer.SendMessagesContext]): when the context ends, Export
// returns with its error. The messages the producer already holds may still reach the broker and are sent again by the
// next flush (the delivery is at least once).
func (e *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	err := e.ensureProducer(ctx)
	if err != nil {
		return fmt.Errorf("writer: %w", err)
	}

	messages := make([]*sarama.ProducerMessage, 0, len(events))
	for _, event := range events {
		data, formatErr := e.formatMessage(event)
		if formatErr != nil {
			return fmt.Errorf("format: %w", formatErr)
		}

		messages = append(messages, &sarama.ProducerMessage{
			Topic: e.Settings.Topic,
			Key:   sarama.StringEncoder(event.GetUserKey()),
			Value: sarama.ByteEncoder(data),
		})
	}

	ctx, span := e.startSend(ctx, messages)
	err = e.send(ctx, messages)
	span.finish(ctx, err)

	return err
}

// Close releases the producer of the exporter. It does nothing for an exporter that never exported, and it can be
// called more than once. An Export that starts after Close began returns [ErrClosed]; the exporter is not used again
// after Close (the relay builds a new one at each reload).
//
// Sarama closes its input channel at Close, which a send still writing to it would race, so Close waits for the sends
// in flight. They end with their context, or at the latest within the timeouts of the sarama configuration.
func (e *Exporter) Close() error {
	e.mu.Lock()
	e.closed = true
	producer := e.sender
	e.sender = nil
	e.mu.Unlock()

	e.sending.Lock()
	defer e.sending.Unlock()

	if producer == nil {
		return nil
	}

	err := producer.Close()
	if err != nil {
		return fmt.Errorf("close kafka producer: %w", err)
	}

	return nil
}

// IsBulk returns false: this exporter sends each event on its own as a Kafka message, it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
}

// startSend starts the producer span of a send, a child of the span of ctx, and injects the trace context (never
// baggage) into the headers of the messages. A producer of a version before 0.11 has no record headers: the span is
// started, the headers are not set (sarama refuses a message with headers then).
func (e *Exporter) startSend(ctx context.Context, messages []*sarama.ProducerMessage) (context.Context, sendSpan) {
	providers := e.Tracing
	if !providers.Enabled() {
		return ctx, sendSpan{}
	}

	ctx, span := providers.TracerFor(scopeName).
		Start(ctx, operationSend+" "+e.Settings.Topic, trace.WithSpanKind(trace.SpanKindProducer))
	if span.IsRecording() {
		span.SetAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(e.Settings.Topic),
			semconv.MessagingOperationName(operationSend),
			semconv.MessagingOperationTypeSend,
			semconv.MessagingBatchMessageCount(len(messages)))
	}

	if e.Settings.Config != nil && e.Settings.Version.IsAtLeast(sarama.V0_11_0_0) {
		// A message stays in the log, readable by every consumer for as long as the topic keeps it: no baggage goes
		// into it (the operator's propagator may carry it). The flush is background work and has none; this keeps it so.
		carrier := propagation.MapCarrier{}
		providers.Propagator.Inject(baggage.ContextWithoutBaggage(ctx), carrier)

		// Build record headers once per batch instead of allocating key/value byte slices for every message.
		var headers []sarama.RecordHeader
		if len(carrier) > 0 {
			headers = make([]sarama.RecordHeader, 0, len(carrier))
			for key, value := range carrier {
				headers = append(headers, sarama.RecordHeader{Key: []byte(key), Value: []byte(value)})
			}
		}

		if len(headers) > 0 {
			for _, msg := range messages {
				if len(msg.Headers) == 0 {
					msg.Headers = headers

					continue
				}

				msg.Headers = append(msg.Headers, headers...)
			}
		}
	}

	return ctx, sendSpan{span: span}
}

// finish ends the span; a failed send is an error status without the message (it can carry a secret). A send that
// did not complete before its deadline passed (the flush deadline included) failed. A send cut because the relay
// stops (the context was cancelled, no deadline) is not an error of the send: the status stays unset.
func (s sendSpan) finish(ctx context.Context, err error) {
	if s.span == nil {
		return
	}

	if err != nil && !tracing.CutByShutdown(ctx) {
		s.span.SetStatus(codes.Error, "send failed")
	}

	s.span.End()
}

// send hands the messages to the producer and waits for the answer, or for the end of the context.
func (e *Exporter) send(ctx context.Context, messages []*sarama.ProducerMessage) error {
	// The read lock is taken under mu, after the check of closed: Close sets closed under mu before it asks for the
	// write lock, so a send that finds closed unset cannot wait behind a Close that drains the producer.
	e.mu.Lock()
	producer, closed := e.sender, e.closed

	if closed || producer == nil {
		e.mu.Unlock()

		return ErrClosed
	}

	e.sending.RLock()
	e.mu.Unlock()

	defer e.sending.RUnlock()

	err := producer.SendMessagesContext(ctx, messages)
	if err != nil {
		return fmt.Errorf("send: %w", err)
	}

	return nil
}

// ensureProducer creates the producer at the first use; it refuses once Close began. The lock is held to read and to
// set the producer, never while the dial runs: a broker that does not answer must not hold [Exporter.Close]. One dial
// is in flight at a time: the other callers wait for its result (or for their context). When Close came during the
// dial, the producer made is closed and never stored.
func (e *Exporter) ensureProducer(ctx context.Context) error {
	for {
		step := e.claim()

		switch {
		case step.err != nil:
			return step.err
		case step.ready:
			return nil
		case step.owner:
			return e.dialProducer(step.call, step.addresses, step.config)
		}

		select {
		case <-step.call.done:
		case <-ctx.Done():
			return fmt.Errorf("producer: %w", context.Cause(ctx))
		}

		if step.call.err != nil {
			return step.call.err
		}
	}
}

// claim is the step of ensureProducer that holds the lock: it reads the state, and makes the dial reservation when
// there is none. The lock is released on every exit, a panic of the preparation included.
func (e *Exporter) claim() claimed {
	e.mu.Lock()
	defer e.mu.Unlock()

	switch {
	case e.closed:
		return claimed{err: ErrClosed}
	case e.sender != nil:
		return claimed{ready: true}
	}

	step := claimed{call: e.dialing}
	step.owner = step.call == nil

	if step.owner {
		step.err = e.prepare()
		if step.err != nil {
			return step
		}

		step.call = &dialCall{done: make(chan struct{})}
		e.dialing = step.call
	}

	step.addresses, step.config = e.Settings.Addresses, e.Settings.Config

	return step
}

// prepare fills the configuration of the producer and checks it. The lock is held.
func (e *Exporter) prepare() error {
	if e.Settings.Config == nil {
		e.Settings.Config = sarama.NewConfig()
		e.Settings.Producer.Return.Successes = true // Needs to be true for sync producers
	}

	validateErr := e.Settings.Validate()
	if validateErr != nil {
		return fmt.Errorf("invalid configuration: %w", validateErr)
	}

	return nil
}

// dialProducer dials as the one dialer, then wakes the callers that wait for the dial.
func (e *Exporter) dialProducer(call *dialCall, addresses []string, config *sarama.Config) error {
	// The reservation is settled on every exit of the dial: when the dial panics, the panic goes on, and the callers
	// that wait get an error, so the next caller dials again.
	completed := false

	defer func() {
		if completed {
			return
		}

		e.mu.Lock()
		e.dialing = nil
		call.err = errDialAborted
		e.mu.Unlock()
		close(call.done)
	}()

	producer, err := sarama.NewSyncProducer(addresses, config)
	completed = true

	var sender sarama.SyncProducerContext

	switch {
	case err != nil:
		err = fmt.Errorf("producer: %w", err)
	default:
		var ok bool

		sender, ok = producer.(sarama.SyncProducerContext)
		if !ok {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = producer.Close()

			err = errNoContext
		}
	}

	e.mu.Lock()
	e.dialing = nil

	closed := e.closed
	if err == nil && !closed {
		e.sender = sender
	}

	call.err = err
	e.mu.Unlock()
	close(call.done)

	if err == nil && closed {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = producer.Close()

		return ErrClosed
	}

	return err
}

// formatMessage returns the event encoded in the selected format. Will always use JSON for now.
func (*Exporter) formatMessage(event exporter.ExportableEvent) ([]byte, error) {
	b, err := json.Marshal(event, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal kafka event: %w", err)
	}

	return b, nil
}
