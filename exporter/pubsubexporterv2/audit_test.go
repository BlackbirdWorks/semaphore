package pubsubexporterv2_test

import (
	"context"
	"math"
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
)

func TestExporter_MarshalAtomicity(t *testing.T) {
	t.Parallel()

	okEvent := func(key string) *exporter.FeatureEvent {
		return &exporter.FeatureEvent{
			Kind: "feature", ContextKind: "", UserKey: "", CreationDate: 0,
			Key: key, Variation: "", Value: "v", Default: false, Version: "", Source: "", Metadata: nil,
		}
	}
	badEvent := &exporter.FeatureEvent{
		Kind: "feature", ContextKind: "", UserKey: "", CreationDate: 0,
		Key: "bad", Variation: "", Value: math.NaN(), Default: false, Version: "", Source: "", Metadata: nil,
	}

	tests := []struct {
		name          string
		events        []exporter.ExportableEvent
		wantErr       bool
		wantPublished int
	}{
		{
			name:          "all valid events published",
			events:        []exporter.ExportableEvent{okEvent("a"), okEvent("b")},
			wantPublished: 2,
		},
		{
			name:          "marshal error on second event publishes nothing",
			events:        []exporter.ExportableEvent{okEvent("ok"), badEvent},
			wantErr:       true,
			wantPublished: 0,
		},
		{
			name:          "marshal error on first event publishes nothing",
			events:        []exporter.ExportableEvent{badEvent, okEvent("ok")},
			wantErr:       true,
			wantPublished: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := pstest.NewServer()

			t.Cleanup(func() {
				//nolint:errcheck // best-effort teardown of fake pubsub server
				_ = srv.Close()
			})

			conn, err := grpc.NewClient(srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)

			t.Cleanup(func() {
				//nolint:errcheck // best-effort teardown of test gRPC connection
				_ = conn.Close()
			})

			const project, topic = "p", "t"

			client, err := pubsub.NewClient(
				context.Background(), project, option.WithGRPCConn(conn), option.WithoutAuthentication(),
			)
			require.NoError(t, err)

			t.Cleanup(func() {
				//nolint:errcheck // best-effort teardown of test pubsub client
				_ = client.Close()
			})

			_, err = client.TopicAdminClient.CreateTopic(context.Background(), &pubsubpb.Topic{
				Name: "projects/" + project + "/topics/" + topic,
			})
			require.NoError(t, err)

			exp := &pubsubexporterv2.Exporter{
				ProjectID: project,
				Topic:     topic,
				Options:   []option.ClientOption{option.WithGRPCConn(conn), option.WithoutAuthentication()},
			}

			exportErr := exp.Export(context.Background(), tt.events)
			if tt.wantErr {
				require.Error(t, exportErr)
			} else {
				require.NoError(t, exportErr)
			}

			assert.Len(t, srv.Messages(), tt.wantPublished)
			require.NoError(t, exp.Close())
		})
	}
}
