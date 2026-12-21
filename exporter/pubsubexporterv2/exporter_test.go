package pubsubexporterv2_test

import (
	"context"
	"encoding/json/v2"
	"log/slog"
	"testing"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/pubsubexporterv2"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
		},
		{
			name: "should use the provided publisher settings for the PubSub publisher",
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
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
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := newTestServer(ctx, t, projectID, topic)

			exp := &pubsubexporterv2.Exporter{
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

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			err := exp.Export(logctx.With(ctx, logger), tt.events)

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

	e := &pubsubexporterv2.Exporter{}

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

		err := json.Unmarshal(message.Data, &event, jsonkit.Lenient())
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

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = server.Close() })

	conn := dial(t, server)

	client, err := pubsub.NewClient(ctx, projectID, option.WithGRPCConn(conn))
	require.NoError(t, err)

	_, err = client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{
		Name: "projects/" + projectID + "/topics/" + topic,
	})
	require.NoError(t, err)
	require.NoError(t, client.Close())

	return server
}

// dial opens a connection to the server. A client closes the connection it is given, so each client has its own.
func dial(t *testing.T, server *pstest.Server) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient(server.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

// TestExporter_Close checks that Close stops the publisher and closes the client once, that a second call and a
// never initialised exporter do nothing, and that the exporter dials again if it is used after Close.
func TestExporter_Close(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []exporter.ExportableEvent
	}{
		{
			name: "an exporter that exported releases its publisher and client",
			events: []exporter.ExportableEvent{&exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				Key:          "k",
				ContextKind:  "",
				UserKey:      "",
				CreationDate: 0,
				Variation:    "",
				Value:        nil,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			}},
		},
		{name: "an exporter that never exported has nothing to release", events: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			server := newTestServer(ctx, t, "fake-project", "fake-topic")

			exp := &pubsubexporterv2.Exporter{
				ProjectID: "fake-project", Topic: "fake-topic",
				Options: []option.ClientOption{option.WithGRPCConn(dial(t, server))},
			}

			if tt.events != nil {
				require.NoError(t, exp.Export(logctx.With(ctx, slog.Default()), tt.events))
			}

			require.NoError(t, exp.Close())
			require.NoError(t, exp.Close(), "a second call does nothing")

			// the exporter dials again if it is used after Close
			exp.Options = []option.ClientOption{option.WithGRPCConn(dial(t, server))}
			require.NoError(t, exp.Export(logctx.With(ctx, slog.Default()), tt.events))
			assert.Len(t, server.Messages(), 2*len(tt.events))
			require.NoError(t, exp.Close())
		})
	}
}

// The client is built by the first flush and used by the next ones: a context that is cancelled after the first
// flush does not stop the second, which has a context of its own. The server sees both messages.
func TestExporter_Export_ClientOutlivesTheFirstFlush(t *testing.T) {
	t.Parallel()

	server := newTestServer(context.Background(), t, "fake-project", "fake-topic")
	exp := &pubsubexporterv2.Exporter{
		ProjectID: "fake-project", Topic: "fake-topic",
		Options: []option.ClientOption{option.WithGRPCConn(dial(t, server))},
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	events := []exporter.ExportableEvent{&exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: "", UserKey: "", CreationDate: 0, Key: "k", Variation: "",
		Value: nil, Default: false, Version: "", Source: "", Metadata: nil,
	}}

	first, cancel := context.WithCancel(logctx.With(context.Background(), slog.Default()))

	require.NoError(t, exp.Export(first, events))
	cancel()

	require.NoError(t, exp.Export(logctx.With(context.Background(), slog.Default()), events))
	assert.Len(t, server.Messages(), 2)
}
