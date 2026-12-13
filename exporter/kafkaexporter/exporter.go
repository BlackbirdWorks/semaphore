package kafkaexporter

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// scopeName is the instrumentation scope of the producer spans.
	scopeName = "github.com/blackbirdworks/semaphore/exporter/kafkaexporter"

	operationSend = "send"
)

// DefaultCloseTimeout is how long [Exporter.Close] waits for the sends in flight when [Exporter.CloseTimeout] is zero.
const DefaultCloseTimeout = 30 * time.Second

var (
	// ErrClosed is the error of an Export that starts after Close began: the exporter sends nothing any more.
	ErrClosed = errors.New("kafka exporter is closed")
	// ErrCloseTimeout is the error of a Close that gave up waiting for the sends in flight. The producer is not closed
	// under them (sarama closes its input channel at Close, which a send still writing to it would race): it is closed
	// by a goroutine of its own as soon as the last send ends, which the timeouts of the sarama configuration bound.
	ErrCloseTimeout = errors.New("kafka sends still in flight")
)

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
	sender  sarama.SyncProducer
	// drained is closed by the last send that ends while Close waits; nil when no Close waits.
	drained chan struct{}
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
	// inflight counts the sends that run on their own goroutine, the abandoned one included.
	inflight int
	// CloseTimeout is how long Close waits for the sends in flight before it gives up with [ErrCloseTimeout].
	// Zero means [DefaultCloseTimeout].
	CloseTimeout time.Duration
	// mu guards sender, drained, abandoned, inflight and closed.
	mu sync.Mutex
	// closed is set when Close began: Export refuses to start.
	closed bool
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
	err := e.ensureProducer()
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
// Sarama documents no safe Close while a send runs, and its Close closes the input channel that a send writes to
// (async_producer.go, shutdown), so Close waits for the sends in flight (one that its context cut included) before it
// closes the producer. It waits at most [Exporter.CloseTimeout]. At that bound Close does not close the producer under
// the send: it returns [ErrCloseTimeout] and a goroutine closes the producer when the last send ends, which the
// timeouts of the sarama configuration bound. Nobody calls Close again (the relay calls it once, in the background of
// the drain), so this goroutine is what keeps the producer from leaking.
func (e *Exporter) Close() error {
	e.mu.Lock()
	e.closed = true
	producer := e.sender

	var drained chan struct{}

	if producer != nil && e.inflight > 0 {
		if e.drained == nil {
			e.drained = make(chan struct{})
		}

		drained = e.drained
	}

	e.sender = nil
	e.mu.Unlock()

	if producer == nil {
		return nil
	}

	if drained != nil {
		err := e.awaitDrained(drained)
		if err != nil {
			go func() {
				<-drained

				_ = producer.Close()
			}()

			return err
		}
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

// awaitDrained waits until the last send in flight ended, or the close timeout passed.
func (e *Exporter) awaitDrained(drained <-chan struct{}) error {
	timeout := e.CloseTimeout
	if timeout <= 0 {
		timeout = DefaultCloseTimeout
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-drained:
		return nil
	case <-timer.C:
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	// the last send may have ended between the timer and the lock
	if e.inflight == 0 {
		return nil
	}

	return fmt.Errorf("close kafka producer: %w: %d after %s", ErrCloseTimeout, e.inflight, timeout)
}

// sendSpan is the producer span of one send; the zero value (tracing off) does nothing.
type sendSpan struct {
	span tracing.Span
}

// startSend starts the producer span of a send, a child of the span of ctx, and injects the trace context (never
// baggage) into the headers of the messages. A producer of a version before 0.11 has no record headers: the span is
// started, the headers are not set (sarama refuses a message with headers then).
func (e *Exporter) startSend(ctx context.Context, messages []*sarama.ProducerMessage) (context.Context, sendSpan) {
	providers := e.Tracing
	if !providers.Enabled() {
		return ctx, sendSpan{}
	}

	ctx, span := providers.Start(ctx, scopeName, operationSend+" "+e.Settings.Topic, trace.SpanKindProducer)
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

		for _, msg := range messages {
			for key, value := range carrier {
				msg.Headers = append(msg.Headers, sarama.RecordHeader{Key: []byte(key), Value: []byte(value)})
			}
		}
	}

	return ctx, sendSpan{span: span}
}

// finish ends the span; a failed send is an error status without the message (it can carry a secret). A send that
// did not complete before its deadline passed (the flush deadline included) failed. A send cut because the relay
// stops (the context was cancelled, no deadline) is not an error of the send: the status stays unset.
func (s sendSpan) finish(ctx context.Context, err error) {
	if err != nil && !tracing.CutByShutdown(ctx) {
		s.span.SetStatus(codes.Error, "send failed")
	}

	s.span.End()
}

// send hands the messages to the producer and waits for the answer, or for the end of the context.
func (e *Exporter) send(ctx context.Context, messages []*sarama.ProducerMessage) error {
	e.mu.Lock()
	earlier := e.abandoned
	e.mu.Unlock()

	if earlier != nil {
		select {
		case <-earlier:
			e.mu.Lock()

			if e.abandoned == earlier {
				e.abandoned = nil
			}

			e.mu.Unlock()
		case <-ctx.Done():
			return fmt.Errorf("send: waiting for the earlier send: %w", ctx.Err())
		}
	}

	held, err := e.enter()
	if err != nil {
		return err
	}

	producer := held.producer

	var (
		done   = make(chan struct{})
		result = make(chan error, 1)
	)

	go func() {
		defer e.leave()
		defer close(done)

		var sendErr error

		// a panic of the producer is the error of the send: the waiter is always released
		panicErr := panicguard.Call(ctx, "kafka send", func() { sendErr = producer.SendMessages(messages) })

		result <- errors.Join(panicErr, sendErr)
	}()

	select {
	case sendErr := <-result:
		if sendErr != nil {
			return fmt.Errorf("send: %w", sendErr)
		}

		return nil
	case <-ctx.Done():
		e.mu.Lock()
		e.abandoned = done
		e.mu.Unlock()

		return fmt.Errorf("send: %w", ctx.Err())
	}
}

// ensureProducer creates the producer at the first use; it refuses once Close began.
func (e *Exporter) ensureProducer() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return ErrClosed
	}

	if e.sender != nil {
		return nil
	}

	return e.initializeProducer()
}

// inflightSend is the producer that a registered send uses.
type inflightSend struct{ producer sarama.SyncProducer }

// enter registers a send in flight and returns the producer it uses; it refuses once Close began.
func (e *Exporter) enter() (inflightSend, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || e.sender == nil {
		return inflightSend{}, ErrClosed
	}

	e.inflight++

	return inflightSend{producer: e.sender}, nil
}

// leave ends the registration of a send; the last one tells a waiting Close.
func (e *Exporter) leave() {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.inflight--

	if e.inflight == 0 && e.drained != nil {
		close(e.drained)

		e.drained = nil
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
