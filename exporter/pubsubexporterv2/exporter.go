package pubsubexporterv2

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"

	"cloud.google.com/go/pubsub/v2"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

var _ exporter.Exporter = &Exporter{}

// Exporter publishes events on a PubSub topic using the v2 API.
type Exporter struct {
	// PublishSettings controls the bundling of published messages.
	// If not set pubsub.DefaultPublishSettings are used.
	PublishSettings *pubsub.PublishSettings
	// publisher facilitates publishing messages on a PubSub topic.
	publisher *pubsub.Publisher
	client    *pubsub.Client
	// ProjectID is a project to which the PubSub topic belongs.
	ProjectID string
	// Topic is the name of a topic on which messages will be published.
	Topic string
	// Options are Google Cloud API options to connect to PubSub.
	Options []option.ClientOption
	// EnableMessageOrdering enables the delivery of ordered keys.
	EnableMessageOrdering bool
}

// Export publishes a PubSub message for each exporter.FeatureEvent received.
func (e *Exporter) Export(
	ctx context.Context,
	_ *slog.Logger,
	events []exporter.ExportableEvent,
) error {
	if e.publisher == nil {
		err := e.initPublisher(ctx)
		if err != nil {
			return err
		}
	}

	results := make([]*pubsub.PublishResult, 0, len(events))
	for _, event := range events {
		messageBody, err := jsonv2.Marshal(event, jsonkit.Wire())
		if err != nil {
			return fmt.Errorf("marshal pubsub event: %w", err)
		}

		res := e.publisher.Publish(ctx, &pubsub.Message{
			Data:       messageBody,
			Attributes: map[string]string{"emitter": "GO Feature Flag"},
		})
		results = append(results, res)
	}

	for _, res := range results {
		_, getErr := res.Get(ctx)
		if getErr != nil {
			// Return the first error encountered.
			return fmt.Errorf("publish pubsub event: %w", getErr)
		}
	}

	return nil
}

// IsBulk always returns false as PubSub exporter sends each exporter.FeatureEvent as a separate message.
func (*Exporter) IsBulk() bool {
	return false
}

// Close stops the publisher and closes the client of the exporter. It does nothing for an exporter that never
// exported, and it can be called more than once. It must not run at the same time as Export: the relay calls it
// after the final flush.
func (e *Exporter) Close() error {
	if e.publisher != nil {
		e.publisher.Stop()
		e.publisher = nil
	}

	client := e.client
	e.client = nil

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("close pubsub client: %w", err)
	}

	return nil
}

// initPublisher inits PubSub publisher according to the provided configuration.
func (e *Exporter) initPublisher(ctx context.Context) error {
	client, err := pubsub.NewClient(ctx, e.ProjectID, e.Options...)
	if err != nil {
		return fmt.Errorf("create pubsub client: %w", err)
	}

	publisher := client.Publisher(e.Topic)
	if e.PublishSettings != nil {
		publisher.PublishSettings = *e.PublishSettings
	}

	publisher.EnableMessageOrdering = e.EnableMessageOrdering

	e.publisher = publisher
	e.client = client

	return nil
}
