package kafkaexporter

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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
	sender sarama.SyncProducer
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
func (e *Exporter) Export(
	_ context.Context,
	_ *slog.Logger,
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

	err := e.sender.SendMessages(messages)
	if err != nil {
		return fmt.Errorf("send: %w", err)
	}

	return nil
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
	if err != nil {
		return fmt.Errorf("close kafka producer: %w", err)
	}

	return nil
}

// IsBulk returns false: this exporter sends each event on its own as a Kafka message, it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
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
