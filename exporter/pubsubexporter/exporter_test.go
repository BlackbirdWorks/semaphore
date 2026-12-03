package pubsubexporter_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"log/slog"
	"testing"

	"cloud.google.com/go/pubsub" //nolint:staticcheck // SA1019: the v1 pubsub exporter is under test
	"cloud.google.com/go/pubsub/pstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/pubsubexporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	const (
		projectID = "fake-project"
		topic     = "fake-topic"
	)

	ctx := context.TODO()
	logger := slog.Default()

	type fields struct {
		publishSettings       *pubsub.PublishSettings
		topic                 string
		badOptions            bool
		enableMessageOrdering bool
	}

	tests := []struct {
		name    string
		events  []exporter.ExportableEvent
		fields  fields
		wantErr bool
	}{
		{
			name: "should publish a single message with the feature event",
			fields: fields{
				topic: topic,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
		},
		{
			name: "should publish multiple messages with feature events",
			fields: fields{
				topic: topic,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         "feature1",
					ContextKind:  "anonymousUser1",
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          "random-key1",
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
				&exporter.FeatureEvent{
					Kind:         "feature2",
					ContextKind:  "anonymousUser2",
					UserKey:      "ABCDEF",
					CreationDate: 1617970527,
					Key:          "random-key2",
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      true,
				},
			},
		},
		{
			name: "should use the provided publisher settings for the PubSub topic",
			fields: fields{
				topic:           topic,
				publishSettings: &pubsub.PublishSettings{CountThreshold: 123},
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
		},
		{
			name: "should enable message ordering if the configuration is set",
			fields: fields{
				topic:                 topic,
				enableMessageOrdering: true,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
		},
		{
			name: "should return an error if there is a problem with creating a PubSub client",
			fields: fields{
				topic:      topic,
				badOptions: true,
			},
			wantErr: true,
		},
		{
			name: "should return an error if publishing a message fails",
			fields: fields{
				topic: "not-existing-topic",
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
				},
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := newTestServer(ctx, t, projectID, topic)

			exp := &pubsubexporter.Exporter{
				ProjectID:             projectID,
				Topic:                 tt.fields.topic,
				Options:               []option.ClientOption{option.WithGRPCConn(dial(t, server))},
				PublishSettings:       tt.fields.publishSettings,
				EnableMessageOrdering: tt.fields.enableMessageOrdering,
			}
			if tt.fields.badOptions {
				exp.Options = []option.ClientOption{
					option.WithAuthCredentialsFile(option.ServiceAccount, "/does/not/exist.json"),
				}
			}

			err := exp.Export(ctx, logger, tt.events)

			if tt.wantErr {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			assertMessages(t, tt.events, server.Messages())
		})
	}
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	e := &pubsubexporter.Exporter{}

	assert.False(t, e.IsBulk(), "PubSub exporter is not a bulk one")
}

func assertMessages(
	t *testing.T,
	expectedEvents []exporter.ExportableEvent,
	messages []*pstest.Message,
) {
	t.Helper()

	events := make([]*exporter.FeatureEvent, len(messages))
	for i, message := range messages {
		assert.Equal(t, map[string]string{"emitter": "GO Feature Flag"}, message.Attributes,
			"message should have associated emitter attribute")

		var event *exporter.FeatureEvent

		err := jsonv2.Unmarshal(message.Data, &event, jsonkit.Lenient())
		require.NoError(t, err)

		events[i] = event
	}

	assert.ElementsMatchf(t, expectedEvents, events, "events should match in any order")
}

// newTestServer starts an in-memory PubSub server (one per test case, so cases can run in parallel without seeing
// each other's messages) with the topic.
func newTestServer(ctx context.Context, t *testing.T, projectID, topic string) *pstest.Server {
	t.Helper()

	server := pstest.NewServer()

	t.Cleanup(func() { server.Close() })

	conn := dial(t, server)

	client, err := pubsub.NewClient(ctx, projectID, option.WithGRPCConn(conn))
	require.NoError(t, err)

	_, err = client.CreateTopic(ctx, topic)
	require.NoError(t, err)
	require.NoError(t, client.Close())

	return server
}

// dial opens a connection to the server. A client closes the connection it is given, so each client has its own.
func dial(t *testing.T, server *pstest.Server) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient(server.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}
