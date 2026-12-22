package pubsubexporterv2

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"sync"
	"time"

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
	// mu guards publisher and client: Export runs from several goroutines and the first call creates them.
	mu sync.Mutex
	// EnableMessageOrdering enables the delivery of ordered keys.
	EnableMessageOrdering bool
}

// Export publishes a PubSub message for each exporter.FeatureEvent received.
func (e *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	publisher, initErr := e.getPublisher(ctx)
	if initErr != nil {
		return initErr
	}

	// Marshal every event before publishing so a failure on a later event does not leave earlier events in flight.
	payloads := make([][]byte, 0, len(events))
	for _, event := range events {
		messageBody, err := jsonv2.Marshal(event, jsonkit.Wire())
		if err != nil {
			return fmt.Errorf("marshal pubsub event: %w", err)
		}

		payloads = append(payloads, messageBody)
	}

	results := make([]*pubsub.PublishResult, 0, len(payloads))
	for _, messageBody := range payloads {
		res := publisher.Publish(ctx, &pubsub.Message{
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
	e.mu.Lock()
	publisher, client := e.publisher, e.client
	e.publisher, e.client = nil, nil
	e.mu.Unlock()

	if publisher != nil {
		publisher.Stop()
	}

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("close pubsub client: %w", err)
	}

	return nil
}

// defaultConstructionBound limits the construction of the client when the flush has no deadline of its own.
const defaultConstructionBound = 30 * time.Second

// constructionBound is the time left to the flush, or defaultConstructionBound when it has no deadline.
func constructionBound(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return defaultConstructionBound
	}

	return max(time.Until(deadline), 0)
}

// getPublisher returns the publisher, creating it with its client on the first call.
func (e *Exporter) getPublisher(ctx context.Context) (*pubsub.Publisher, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.publisher == nil {
		err := e.initPublisher(ctx)
		if err != nil {
			return nil, err
		}
	}

	return e.publisher, nil
}

// initPublisher inits PubSub publisher according to the provided configuration.
func (e *Exporter) initPublisher(ctx context.Context) error {
	// The client outlives the flush that builds it: it keeps the values of the context, not its cancellation. Only
	// the construction is bounded (a blocking dial, grpc.WithBlock, must not hold e.mu for ever): with the pinned
	// libraries the built client does not keep this context (token fetches use the context of each call, the
	// connection pool is not tied to the dial context), so it is cancelled when NewClient returns.
	buildCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), constructionBound(ctx))
	defer cancel()

	client, err := pubsub.NewClient(buildCtx, e.ProjectID, e.Options...)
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
